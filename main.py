import argparse
from math import isqrt
from time import perf_counter

from thread_pool import ThreadPool


def sum_divisors(results: list[int], completed: bytearray, index: int) -> None:
    number = 10_000 + index % 10_000
    total = 0
    for divisor in range(1, isqrt(number) + 1):
        quotient, remainder = divmod(number, divisor)
        if remainder == 0:
            total += divisor
            if quotient != divisor:
                total += quotient
    results[index] = total
    completed[index] += 1


def main() -> None:
    parser = argparse.ArgumentParser(description="Проверка пула потоков")
    parser.add_argument("--workers", type=int, default=4, help="число потоков")
    parser.add_argument("--tasks", type=int, default=1_000_000, help="число задач")
    args = parser.parse_args()
    if args.workers < 1 or args.tasks < 1:
        parser.error("Число потоков и задач должно быть положительным")

    # У каждой задачи своя ячейка результата и своя отметка выполнения.
    results = [0] * args.tasks
    completion_marks = bytearray(args.tasks)
    start = perf_counter()
    with ThreadPool(args.workers) as pool:
        for index in range(args.tasks):
            pool.submit(sum_divisors, results, completion_marks, index)
        pool.wait()
    elapsed = perf_counter() - start

    completed = completion_marks.count(1)
    if completed != args.tasks:
        raise RuntimeError(f"Ровно один раз выполнено {completed} из {args.tasks} задач")
    print(f"Потоков: {args.workers}")
    print(f"Выполнено задач: {completed:,} из {args.tasks:,}".replace(",", " "))
    print(f"Контрольная сумма результатов: {sum(results):,}".replace(",", " "))
    print(f"Время: {elapsed:.3f} с")


if __name__ == "__main__":
    main()
