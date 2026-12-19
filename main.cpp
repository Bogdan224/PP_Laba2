#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <mutex>
#include <queue>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using Clock = std::chrono::steady_clock;

struct Result {
    std::uint64_t number;
    bool prime;
    std::size_t node;
};

struct NodeQueue {
    std::queue<Result> items;
    std::mutex mutex;
    std::condition_variable ready;
    bool finished = false;
};

struct Statistics {
    std::size_t read = 0;
    std::size_t written = 0;
};

bool isPrime(std::uint64_t n) {
    if (n < 2)
        return false;

    if (n == 2)
        return true;

    if (n % 2 == 0)
        return false;

    for (std::uint64_t d = 3; d <= n / d; d += 2) {
        if (n % d == 0)
            return false;
    }

    return true;
}

void sleepMs(unsigned ms) {
    if (ms != 0)
        std::this_thread::sleep_for(
            std::chrono::milliseconds(ms));
}

void readerWorker(
    std::size_t node,
    std::ifstream& input,
    std::mutex& inputMutex,
    NodeQueue& queue,
    Statistics& stats,
    unsigned computeDelayMs)
{
    std::string line;

    while (true) {
        std::uint64_t value = 0;

        {
            std::lock_guard<std::mutex> lock(inputMutex);

            if (!std::getline(input, line))
                break;

            std::istringstream parser(line);

            if (!(parser >> value) ||
                (parser >> std::ws && !parser.eof())) {
                std::cerr << "Некорректная строка: "
                          << line << '\n';
                continue;
            }
        }

        bool prime = isPrime(value);

        sleepMs(computeDelayMs);

        {
            std::lock_guard<std::mutex> lock(queue.mutex);

            queue.items.push(
                Result{value, prime, node});

            ++stats.read;
        }

        queue.ready.notify_one();
    }

    {
        std::lock_guard<std::mutex> lock(queue.mutex);
        queue.finished = true;
    }

    queue.ready.notify_one();
}

void writerWorker(
    NodeQueue& queue,
    std::ofstream& output,
    std::mutex& outputMutex,
    Statistics& stats,
    unsigned writerDelayMs)
{
    while (true) {
        Result result;

        {
            std::unique_lock<std::mutex> lock(queue.mutex);

            queue.ready.wait(lock, [&] {
                return !queue.items.empty()
                    || queue.finished;
            });

            if (queue.items.empty() && queue.finished)
                break;

            result = queue.items.front();
            queue.items.pop();
        }

        // Задержка для моделирования скорости записи
        sleepMs(writerDelayMs);

        {
            std::lock_guard<std::mutex> lock(outputMutex);

            output << result.number << ';'
                   << (result.prime ? "да" : "нет")
                   << ';' << result.node << '\n';

            output.flush();

            if (!output) {
                std::cerr << "Ошибка записи файла\n";
                std::exit(EXIT_FAILURE);
            }

            ++stats.written;
        }
    }
}

int main(int argc, char* argv[]) {

    if (argc < 3 || argc > 6) {
        std::cerr
            << "Использование: " << argv[0]
            << " input.txt output.csv"
            << " [число_узлов=2]"
            << " [задержка_вычисления=0]"
            << " [задержка_записи=0]\n";

        return EXIT_FAILURE;
    }

    std::string inputPath = argv[1];
    std::string outputPath = argv[2];

    std::size_t nodes =
        (argc >= 4) ? std::stoul(argv[3]) : 2;

    unsigned computeDelayMs =
        (argc >= 5) ? std::stoul(argv[4]) : 0;

    unsigned writerDelayMs =
        (argc >= 6) ? std::stoul(argv[5]) : 0;

    if (nodes == 0 || nodes > 32) {
        std::cerr << "Число узлов должно быть от 1 до 32\n";
        return EXIT_FAILURE;
    }

    std::ifstream input(inputPath);

    if (!input) {
        std::cerr << "Не удалось открыть входной файл\n";
        return EXIT_FAILURE;
    }

    std::ofstream output(outputPath, std::ios::trunc);

    if (!output) {
        std::cerr << "Не удалось открыть выходной файл\n";
        return EXIT_FAILURE;
    }

    output << "Число;Простое;Узел\n";

    std::mutex inputMutex;
    std::mutex outputMutex;

    std::vector<NodeQueue> queues(nodes);
    std::vector<Statistics> stats(nodes);

    std::vector<std::thread> readers;
    std::vector<std::thread> writers;

    readers.reserve(nodes);
    writers.reserve(nodes);

    const auto start = Clock::now();

    // Создание и запуск узлов
    for (std::size_t i = 0; i < nodes; ++i) {

        writers.emplace_back(
            writerWorker,
            std::ref(queues[i]),
            std::ref(output),
            std::ref(outputMutex),
            std::ref(stats[i]),
            writerDelayMs
        );

        readers.emplace_back(
            readerWorker,
            i,
            std::ref(input),
            std::ref(inputMutex),
            std::ref(queues[i]),
            std::ref(stats[i]),
            computeDelayMs
        );
    }

    for (auto& thread : readers)
        thread.join();

    for (auto& thread : writers)
        thread.join();

    const auto finish = Clock::now();

    std::size_t totalRead = 0;
    std::size_t totalWritten = 0;

    for (const auto& s : stats) {
        totalRead += s.read;
        totalWritten += s.written;
    }

    std::cout << "Количество узлов: "
              << nodes << '\n';

    std::cout << "Обработано чисел: "
              << totalRead << '\n';

    std::cout << "Записано результатов: "
              << totalWritten << '\n';

    std::cout << "Время работы: "
              << std::chrono::duration<double>(
                    finish - start).count()
              << " с\n";

    std::cout << "Результаты сохранены в: "
              << outputPath << '\n';

    return (totalRead == totalWritten)
        ? EXIT_SUCCESS
        : EXIT_FAILURE;
}
