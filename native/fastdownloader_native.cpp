/* fastdownloader native worker kernel.
 *
 * The extension is deliberately small: it owns thread creation and worker
 * scheduling, while every Python callback still runs through the CPython
 * API.  Keeping I/O and resume logic in Python means the optional native
 * backend and the pure-Python fallback behave identically.
 */

#define PY_SSIZE_T_CLEAN
#include <Python.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <exception>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace {

struct ThreadState {
    PyObject *target = nullptr;
    std::string name;
    std::thread thread;
    std::mutex mutex;
    std::condition_variable cv;
    bool started = false;
    bool done = false;
    bool joined = false;
    bool target_released = false;
    unsigned long long ident = 0;

    ~ThreadState() {
        /* A detached thread still holds this state.  Detaching again from
         * inside that thread is safe and avoids std::terminate in ~thread. */
        if (thread.joinable()) {
            thread.detach();
        }
    }

    /* Must be called with the GIL held. */
    void release_target() {
        if (!target_released && target != nullptr) {
            target_released = true;
            Py_DECREF(target);
            target = nullptr;
        }
    }
};

struct ThreadObject {
    PyObject_HEAD
    std::shared_ptr<ThreadState> *state;
};

PyObject *thread_new(PyTypeObject *type, PyObject *, PyObject *) {
    auto *self = reinterpret_cast<ThreadObject *>(type->tp_alloc(type, 0));
    if (self == nullptr) {
        return nullptr;
    }
    self->state = new (std::nothrow) std::shared_ptr<ThreadState>();
    if (self->state == nullptr) {
        Py_DECREF(self);
        return PyErr_NoMemory();
    }
    return reinterpret_cast<PyObject *>(self);
}

int thread_init(ThreadObject *self, PyObject *args, PyObject *kwargs) {
    PyObject *target = nullptr;
    PyObject *name_obj = Py_None;
    PyObject *daemon_obj = Py_True;
    static const char *kwlist[] = {"target", "name", "daemon", nullptr};

    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "O|OO:Thread", const_cast<char **>(kwlist),
                                     &target, &name_obj, &daemon_obj)) {
        return -1;
    }
    if (!PyCallable_Check(target)) {
        PyErr_SetString(PyExc_TypeError, "target must be callable");
        return -1;
    }

    const char *name = nullptr;
    if (name_obj != Py_None) {
        if (!PyUnicode_Check(name_obj)) {
            PyErr_SetString(PyExc_TypeError, "name must be a string");
            return -1;
        }
        name = PyUnicode_AsUTF8(name_obj);
        if (name == nullptr) {
            return -1;
        }
    }

    auto state = std::make_shared<ThreadState>();
    state->name = name != nullptr ? name : "fastdownloader-native";
    state->ident = 0;
    Py_INCREF(target);
    state->target = target;
    *self->state = std::move(state);
    return 0;
}

void thread_dealloc(ThreadObject *self) {
    if (self->state != nullptr) {
        auto state = *self->state;
        if (state) {
            /* tp_dealloc always runs with the GIL held.  If the thread was
             * never started no other owner exists, so release its target. */
            if (!state->started) {
                state->release_target();
            }
        }
        delete self->state;
        self->state = nullptr;
    }
    Py_TYPE(self)->tp_free(reinterpret_cast<PyObject *>(self));
}

PyObject *thread_start(ThreadObject *self, PyObject *) {
    auto state = *self->state;
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        if (state->started) {
            PyErr_SetString(PyExc_RuntimeError, "threads can only be started once");
            return nullptr;
        }
        state->started = true;
    }

    try {
        state->thread = std::thread([state]() {
            const unsigned long long ident =
                static_cast<unsigned long long>(std::hash<std::thread::id>{}(std::this_thread::get_id()));
            {
                std::lock_guard<std::mutex> lock(state->mutex);
                state->ident = ident;
            }

            PyGILState_STATE gil = PyGILState_Ensure();
            PyObject *result = PyObject_CallNoArgs(state->target);
            if (result == nullptr) {
                PyErr_WriteUnraisable(state->target);
            } else {
                Py_DECREF(result);
            }
            state->release_target();
            PyGILState_Release(gil);

            {
                std::lock_guard<std::mutex> lock(state->mutex);
                state->done = true;
            }
            state->cv.notify_all();
        });
    } catch (const std::exception &exc) {
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            state->started = false;
        }
        PyErr_Format(PyExc_RuntimeError, "could not start native thread: %s", exc.what());
        return nullptr;
    } catch (...) {
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            state->started = false;
        }
        PyErr_SetString(PyExc_RuntimeError, "could not start native thread");
        return nullptr;
    }
    Py_RETURN_NONE;
}

PyObject *thread_join(ThreadObject *self, PyObject *args, PyObject *kwargs) {
    static const char *kwlist[] = {"timeout", nullptr};
    PyObject *timeout_obj = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "|O:join", const_cast<char **>(kwlist),
                                     &timeout_obj)) {
        return nullptr;
    }
    auto state = *self->state;
    if (!state->started) {
        PyErr_SetString(PyExc_RuntimeError, "cannot join thread before it is started");
        return nullptr;
    }

    bool use_timeout = timeout_obj != Py_None;
    double timeout = -1.0;
    if (use_timeout) {
        timeout = PyFloat_AsDouble(timeout_obj);
        if (timeout == -1.0 && PyErr_Occurred()) {
            return nullptr;
        }
    }

    bool should_join = false;
    {
        std::unique_lock<std::mutex> lock(state->mutex);
        /* The worker needs the GIL to execute its Python target, so the
         * joining thread must not hold it while waiting. */
        Py_BEGIN_ALLOW_THREADS
        if (timeout_obj == Py_None || timeout < 0.0) {
            state->cv.wait(lock, [state]() { return state->done; });
        } else {
            state->cv.wait_for(lock, std::chrono::duration<double>(timeout),
                               [state]() { return state->done; });
        }
        Py_END_ALLOW_THREADS
        if (state->done && !state->joined) {
            state->joined = true;
            should_join = true;
        }
    }

    if (should_join && state->thread.joinable()) {
        Py_BEGIN_ALLOW_THREADS
        state->thread.join();
        Py_END_ALLOW_THREADS
    }
    Py_RETURN_NONE;
}

PyObject *thread_is_alive(ThreadObject *self, PyObject *) {
    auto state = *self->state;
    std::lock_guard<std::mutex> lock(state->mutex);
    return PyBool_FromLong(state->started && !state->done);
}

PyObject *thread_get_name(ThreadObject *self, void *) {
    auto state = *self->state;
    std::lock_guard<std::mutex> lock(state->mutex);
    return PyUnicode_FromString(state->name.c_str());
}

PyObject *thread_get_ident(ThreadObject *self, void *) {
    auto state = *self->state;
    std::lock_guard<std::mutex> lock(state->mutex);
    if (!state->started) {
        Py_RETURN_NONE;
    }
    return PyLong_FromUnsignedLongLong(state->ident);
}

PyObject *thread_get_daemon(ThreadObject *, void *) { return PyBool_FromLong(1); }

PyGetSetDef thread_getset[] = {
    {"name", reinterpret_cast<getter>(thread_get_name), nullptr, "worker name", nullptr},
    {"ident", reinterpret_cast<getter>(thread_get_ident), nullptr, "native thread identifier", nullptr},
    {"daemon", reinterpret_cast<getter>(thread_get_daemon), nullptr, "native threads are daemon-like", nullptr},
    {nullptr, nullptr, nullptr, nullptr, nullptr},
};

PyMethodDef thread_methods[] = {
    {"start", reinterpret_cast<PyCFunction>(thread_start), METH_NOARGS, "Start the native worker."},
    {"join", reinterpret_cast<PyCFunction>(reinterpret_cast<void (*)(void)>(thread_join)),
     METH_VARARGS | METH_KEYWORDS, "Wait for the worker to finish."},
    {"is_alive", reinterpret_cast<PyCFunction>(thread_is_alive), METH_NOARGS, "Return True while running."},
    {nullptr, nullptr, 0, nullptr},
};

PyTypeObject ThreadType = {
    PyVarObject_HEAD_INIT(nullptr, 0) "fastdownloader._native.Thread", /* tp_name */
    sizeof(ThreadObject),                                       /* tp_basicsize */
    0,                                                          /* tp_itemsize */
    reinterpret_cast<destructor>(thread_dealloc),               /* tp_dealloc */
    0,                                                          /* tp_vectorcall_offset */
    nullptr,                                                    /* tp_getattr */
    nullptr,                                                    /* tp_setattr */
    nullptr,                                                    /* tp_as_async */
    nullptr,                                                    /* tp_repr */
    nullptr,                                                    /* tp_as_number */
    nullptr,                                                    /* tp_as_sequence */
    nullptr,                                                    /* tp_as_mapping */
    nullptr,                                                    /* tp_hash */
    nullptr,                                                    /* tp_call */
    nullptr,                                                    /* tp_str */
    nullptr,                                                    /* tp_getattro */
    nullptr,                                                    /* tp_setattro */
    nullptr,                                                    /* tp_as_buffer */
    Py_TPFLAGS_DEFAULT,                                         /* tp_flags */
    "A native std::thread wrapper executing a Python callable.",/* tp_doc */
    nullptr,                                                    /* tp_traverse */
    nullptr,                                                    /* tp_clear */
    nullptr,                                                    /* tp_richcompare */
    0,                                                          /* tp_weaklistoffset */
    nullptr,                                                    /* tp_iter */
    nullptr,                                                    /* tp_iternext */
    thread_methods,                                             /* tp_methods */
    nullptr,                                                    /* tp_members */
    thread_getset,                                              /* tp_getset */
    nullptr,                                                    /* tp_base */
    nullptr,                                                    /* tp_dict */
    nullptr,                                                    /* tp_descr_get */
    nullptr,                                                    /* tp_descr_set */
    0,                                                          /* tp_dictoffset */
    reinterpret_cast<initproc>(thread_init),                    /* tp_init */
    nullptr,                                                    /* tp_alloc */
    thread_new,                                                 /* tp_new */
};

PyObject *native_run_parallel(PyObject *, PyObject *args) {
    PyObject *tasks_obj = nullptr;
    int max_workers = 1;
    if (!PyArg_ParseTuple(args, "Oi:run_parallel", &tasks_obj, &max_workers)) {
        return nullptr;
    }
    if (max_workers < 1) {
        PyErr_SetString(PyExc_ValueError, "max_workers must be >= 1");
        return nullptr;
    }

    PyObject *tasks_seq = PySequence_Fast(tasks_obj, "tasks must be a sequence of callables");
    if (tasks_seq == nullptr) {
        return nullptr;
    }
    const Py_ssize_t count = PySequence_Fast_GET_SIZE(tasks_seq);
    if (count == 0) {
        Py_DECREF(tasks_seq);
        return PyList_New(0);
    }

    std::vector<PyObject *> tasks(static_cast<std::size_t>(count), nullptr);
    for (Py_ssize_t i = 0; i < count; ++i) {
        PyObject *task = PySequence_Fast_GET_ITEM(tasks_seq, i);
        if (!PyCallable_Check(task)) {
            for (PyObject *held : tasks) {
                Py_XDECREF(held);
            }
            Py_DECREF(tasks_seq);
            PyErr_SetString(PyExc_TypeError, "every task must be callable");
            return nullptr;
        }
        Py_INCREF(task);
        tasks[static_cast<std::size_t>(i)] = task;
    }

    const std::size_t total = static_cast<std::size_t>(count);
    const std::size_t worker_count = std::min<std::size_t>(static_cast<std::size_t>(max_workers), total);
    std::atomic<std::size_t> next{0};
    std::vector<PyObject *> results(total, nullptr);
    std::mutex error_mutex;
    PyObject *error_type = nullptr;
    PyObject *error_value = nullptr;
    PyObject *error_tb = nullptr;

    auto worker = [&]() {
        for (;;) {
            const std::size_t index = next.fetch_add(1);
            if (index >= total) {
                return;
            }
            PyGILState_STATE gil = PyGILState_Ensure();
            PyObject *result = PyObject_CallNoArgs(tasks[index]);
            if (result != nullptr) {
                results[index] = result;
            } else {
                PyObject *type = nullptr;
                PyObject *value = nullptr;
                PyObject *tb = nullptr;
                PyErr_Fetch(&type, &value, &tb);
                PyErr_NormalizeException(&type, &value, &tb);
                std::lock_guard<std::mutex> lock(error_mutex);
                if (error_type == nullptr) {
                    error_type = type;
                    error_value = value;
                    error_tb = tb;
                } else {
                    Py_XDECREF(type);
                    Py_XDECREF(value);
                    Py_XDECREF(tb);
                }
            }
            PyGILState_Release(gil);
        }
    };

    std::vector<std::thread> threads;
    threads.reserve(worker_count);
    try {
        for (std::size_t i = 0; i < worker_count; ++i) {
            threads.emplace_back(worker);
        }
    } catch (const std::exception &exc) {
        /* Let already-started workers drain the queue, then clean up. */
        for (std::thread &thread : threads) {
            if (thread.joinable()) {
                thread.join();
            }
        }
        for (PyObject *task : tasks) {
            Py_XDECREF(task);
        }
        for (PyObject *result : results) {
            Py_XDECREF(result);
        }
        Py_DECREF(tasks_seq);
        PyErr_Format(PyExc_RuntimeError, "could not create worker pool: %s", exc.what());
        return nullptr;
    }

    Py_BEGIN_ALLOW_THREADS
    for (std::thread &thread : threads) {
        thread.join();
    }
    Py_END_ALLOW_THREADS

    PyObject *list = PyList_New(count);
    if (list == nullptr) {
        for (PyObject *task : tasks) {
            Py_DECREF(task);
        }
        for (PyObject *result : results) {
            Py_XDECREF(result);
        }
        Py_DECREF(tasks_seq);
        return nullptr;
    }
    for (Py_ssize_t i = 0; i < count; ++i) {
        PyObject *item = results[static_cast<std::size_t>(i)];
        if (item == nullptr) {
            item = Py_None;
            Py_INCREF(item);
        }
        PyList_SET_ITEM(list, i, item);
    }
    for (PyObject *task : tasks) {
        Py_DECREF(task);
    }
    Py_DECREF(tasks_seq);

    if (error_type != nullptr) {
        Py_DECREF(list);
        PyErr_Restore(error_type, error_value, error_tb);
        return nullptr;
    }
    return list;
}

PyMethodDef module_methods[] = {
    {"run_parallel", native_run_parallel, METH_VARARGS,
     "Run callables on a native worker pool, preserving input order."},
    {nullptr, nullptr, 0, nullptr},
};

PyModuleDef module_def = {
    PyModuleDef_HEAD_INIT,
    "_native",
    "C++ worker kernel for fastdownloader (optional acceleration backend).",
    -1,
    module_methods,
    nullptr,
    nullptr,
    nullptr,
    nullptr,
};

}  // namespace

PyMODINIT_FUNC PyInit__native(void) {
    if (PyType_Ready(&ThreadType) < 0) {
        return nullptr;
    }
    PyObject *module = PyModule_Create(&module_def);
    if (module == nullptr) {
        return nullptr;
    }
    Py_INCREF(&ThreadType);
    if (PyModule_AddObject(module, "Thread", reinterpret_cast<PyObject *>(&ThreadType)) < 0) {
        Py_DECREF(&ThreadType);
        Py_DECREF(module);
        return nullptr;
    }
    if (PyModule_AddStringConstant(module, "backend", "cpp") < 0 ||
        PyModule_AddStringConstant(module, "__version__", "0.1.0") < 0) {
        Py_DECREF(module);
        return nullptr;
    }
    return module;
}
