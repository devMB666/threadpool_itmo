import unittest
from threading import Barrier, Event, current_thread

from thread_pool import ThreadPool


class ThreadPoolTests(unittest.TestCase):
    def test_reuses_all_workers_after_idle(self):
        barrier = Barrier(3, timeout=5)

        def record_worker(batch):
            batch.append(current_thread())
            barrier.wait()

        first, second = [], []
        with ThreadPool(3) as pool:
            for batch in (first, second):
                for _ in range(3):
                    pool.submit(record_worker, batch)
                pool.wait()
        self.assertEqual(len(set(first)), 3)
        self.assertEqual(set(first), set(second))
        self.assertTrue(all(not t.is_alive() for t in first))

    def test_wait_includes_running_task(self):
        started = Event()
        release = Event()
        returned = Event()

        def task():
            started.set()
            release.wait(5)

        def wait_for_pool():
            pool.wait()
            returned.set()

        with ThreadPool(1) as pool, ThreadPool(1) as observer:
            pool.submit(task)
            self.assertTrue(started.wait(5))
            observer.submit(wait_for_pool)
            try:
                self.assertFalse(returned.wait(0.05))
            finally:
                release.set()
            self.assertTrue(returned.wait(5))

    def test_shutdown_drains_queue_and_rejects_new_tasks(self):
        results = []
        with ThreadPool(1, queue_size=2) as pool:
            for i in range(100):
                pool.submit(results.append, i)
        self.assertEqual(results, list(range(100)))
        with self.assertRaises(RuntimeError):
            pool.submit(results.append, 100)

    def test_failure_does_not_stop_worker(self):
        results = []
        with ThreadPool(1) as pool:
            pool.submit(int, "oops")
            pool.submit(results.append, 1)
            with self.assertRaises(RuntimeError) as error:
                pool.wait()
            self.assertIsInstance(error.exception.__cause__, ValueError)
            self.assertEqual(results, [1])
            pool.submit(results.append, 2)
        self.assertEqual(results, [1, 2])

    def test_invalid_sizes(self):
        for workers, capacity in [(0, 1), (-1, 1), (2, 0)]:
            with self.assertRaises(ValueError):
                ThreadPool(workers, capacity)


if __name__ == "__main__":
    unittest.main()
