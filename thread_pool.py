from collections import deque
from threading import Condition, Lock, Thread, current_thread
from typing import Callable


class ThreadPool:
    """Пул с фиксированным числом потоков и ограниченной очередью FIFO."""

    def __init__(self, workers: int, queue_size: int = 4096):
        if workers < 1 or queue_size < 1:
            raise ValueError("Число потоков и размер очереди должны быть положительными")

        self._tasks = deque()
        self._capacity = queue_size
        self._active = 0
        self._closed = False
        self._error = None

        # Все три условия защищают одно и то же состояние пула.
        lock = Lock()
        self._work = Condition(lock)
        self._space = Condition(lock)
        self._idle = Condition(lock)
        self._threads = [
            Thread(target=self._worker, name=f"worker-{i}") for i in range(workers)
        ]
        try:
            for thread in self._threads:
                thread.start()
        except BaseException:
            self.shutdown()
            raise

    def submit(self, fn: Callable, /, *args, **kwargs) -> None:
        """Добавить задачу, при необходимости дождавшись места в очереди."""
        if not callable(fn):
            raise TypeError("Задача должна быть вызываемым объектом")
        with self._space:
            while len(self._tasks) >= self._capacity and not self._closed:
                if current_thread() in self._threads:
                    raise RuntimeError("Рабочий поток не может ждать места в очереди")
                self._space.wait()
            if self._closed:
                raise RuntimeError("Пул закрыт")
            self._tasks.append((fn, args, kwargs))
            self._work.notify()

    def _worker(self) -> None:
        while True:
            with self._work:
                while not self._tasks and not self._closed:
                    self._work.wait()
                if not self._tasks:
                    return
                fn, args, kwargs = self._tasks.popleft()
                self._active += 1
                self._space.notify()

            try:
                fn(*args, **kwargs)
            except BaseException as exc:
                with self._idle:
                    if self._error is None:
                        self._error = exc
            finally:
                del fn, args, kwargs
                with self._idle:
                    self._active -= 1
                    if not self._tasks and not self._active:
                        self._idle.notify_all()

    def wait(self) -> None:
        """Дождаться простоя и сообщить о первой ошибке с прошлого ожидания."""
        if current_thread() in self._threads:
            raise RuntimeError("Рабочий поток не может ждать завершения самого себя")
        with self._idle:
            while self._tasks or self._active:
                self._idle.wait()
            error, self._error = self._error, None
        if error is not None:
            raise RuntimeError("Ошибка выполнения задачи") from error

    def shutdown(self) -> None:
        """Закрыть приём задач, выполнить оставшиеся и остановить потоки."""
        if current_thread() in self._threads:
            raise RuntimeError("Рабочий поток не может закрыть свой пул")
        with self._work:
            self._closed = True
            self._work.notify_all()
            self._space.notify_all()
        for thread in self._threads:
            if thread.ident is not None:
                thread.join()
        self.wait()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.shutdown()
