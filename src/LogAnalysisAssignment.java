import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/*
 * ПРАКТИЧЕСКОЕ ЗАДАНИЕ: МНОГОПОТОЧНЫЙ АНАЛИЗ ЛОГОВ ВЕБ-СЕРВЕРА
 *
 * Крупные части задания:
 * 1. Сгенерировать набор настоящих файлов с логами.
 * 2. Реализовать разбор строк и последовательный отчёт.
 * 3. Распараллелить обработку нескольких файлов через ExecutorService.
 * 4. Сделать общую статистику потокобезопасной.
 * 5. Ограничить число одновременно читаемых файлов через Semaphore.
 * 6. Добавить Atomic-счётчики, CAS и корректное ожидание завершения.
 * 7. Реализовать досрочную остановку анализа через volatile.
 * 8. Сформулировать и доказать инварианты корректности и отсутствия дедлоков.
 * 9. Реализовать обработку повреждённых файлов и частичный отчёт.
 *
 * ФАЙЛ МОЖНО ЗАПУСТИТЬ САМОСТОЯТЕЛЬНО:
 *   java LogAnalysisAssignment generate logs 20 1000
 *   java LogAnalysisAssignment check
 *
 * Первая команда создаёт каталог logs и файлы access-000.log, access-001.log и т.д.
 * Аргументы: каталог, количество файлов, количество строк в каждом файле.
 * Вторая команда выполняет встроенную проверку генератора и итератора строк.
 *
 * ФОРМАТ СТРОКИ:
 *   METHOD PATH STATUS RESPONSE_BYTES DURATION_MILLIS
 * Например:
 *   GET /api/users 200 820 4
 *
 * Поля разделены одним или несколькими пробелами.
 * Успешный запрос имеет статус от 200 до 399 включительно.
 * Ошибочный запрос имеет статус от 400 и выше.
 *
 * ГОТОВЫЕ СТРУКТУРЫ:
 *   LogEntry       — одна разобранная запись.
 *   LogFile        — путь к одному файлу.
 *   PathStatistics — неизменяемая статистика одного URL.
 *   Report         — итоговый отчёт.
 *   LogFileLines   — итератор строк файла.
 *   GenerateLogs   — генератор входных файлов.
 *
 * ВАЖНО ПРО LogFileLines:
 * Итератор потоконебезопасен. Один экземпляр Iterator<String> нельзя читать
 * из нескольких потоков одновременно. Каждый поток должен получить собственный
 * итератор для своего файла. Нельзя разделить один итератор между задачами.
 * Сам файл можно читать параллельно разными потоками только при условии, что
 * каждый поток создаёт отдельный итератор.
 *
 * ЧАСТИ ЗАДАНИЯ:
 *
 * 1. РАЗБОР СТРОКИ
 * Реализуйте преобразование одной строки в LogEntry. Проверьте количество
 * полей, преобразуйте числовые значения и выбрасывайте понятную ошибку для
 * повреждённой строки.
 *
 * 2. ПОСЛЕДОВАТЕЛЬНЫЙ ОТЧЁТ
 * Напишите обработку всех файлов одним потоком. Для каждого URL собирайте
 * количество запросов, количество успешных запросов и ошибок, объём ответов,
 * суммарное и максимальное время обработки. Этот вариант станет эталоном для
 * проверки многопоточной версии.
 *
 * 3. ПАРАЛЛЕЛЬНАЯ ОБРАБОТКА ФАЙЛОВ
 * Создайте фиксированный ExecutorService. Каждый файл обрабатывается отдельной
 * задачей. Рабочий поток создаёт собственный LogFileLines.Iterator, читает свой
 * файл и передаёт записи в общий аккумулятор. Главный поток должен дождаться
 * завершения всех файлов и только потом построить Report.
 *
 * 4. ПОТОКОБЕЗОПАСНАЯ СТАТИСТИКА
 * Реализуйте аккумулятор статистики. Сначала допустимо использовать один общий
 * synchronized-метод. Затем реализуйте вариант с отдельным synchronized-аккумулятором
 * для каждого URL и ConcurrentHashMap. Сравните эти варианты на данных, где почти
 * все запросы относятся к одному URL, и на данных с большим числом URL.
 *
 * 5. ОГРАНИЧЕНИЕ ЧТЕНИЯ ФАЙЛОВ
 * Добавьте Semaphore, ограничивающий число файлов, которые могут обрабатываться
 * одновременно. Рабочих потоков может быть больше разрешений семафора. Разрешение
 * нужно получить перед чтением файла и гарантированно вернуть после завершения.
 * Добавьте наблюдение за текущим и максимальным числом активных файлов.
 *
 * 6. ATOMIC-СЧЁТЧИКИ И CAS
 * Добавьте счётчики обработанных файлов, прочитанных строк, корректных записей,
 * повреждённых записей, ошибок чтения и активных файлов. Для максимального числа
 * активных файлов используйте AtomicInteger и compareAndSet. Обычные изменяемые
 * int/long для этих глобальных счётчиков не используйте.
 *
 * 7. ОЖИДАНИЕ ЗАВЕРШЕНИЯ
 * Организуйте ожидание всех файлов через CountDownLatch либо через набор Future.
 * Завершение задачи должно учитываться даже при исключении. ExecutorService нужно
 * корректно закрыть и дождаться его завершения.
 *
 * CountDownLatch — это одноразовый счётчик-сигнал. Его создают с начальным
 * числом, например равным количеству файлов. Главный поток вызывает await()
 * и блокируется, пока счётчик не станет равен нулю. Каждая завершившаяся задача
 * один раз вызывает countDown(), уменьшая счётчик. Когда последний счётчик
 * уменьшен до нуля, все ожидающие потоки продолжают работу. Увеличить latch
 * обратно или использовать его повторно нельзя, поэтому для нового запуска
 * создаётся новый объект. Вызов countDown() нужно помещать в finally, чтобы
 * исключение в задаче не оставило главный поток ждать бесконечно.
 *
 * 8. ДОСРОЧНАЯ ОСТАНОВКА
 * Добавьте volatile-флаг остановки. После остановки новые строки не начинают
 * обрабатываться, а уже начатая операция может завершиться. Опишите, какие данные
 * входят в частичный отчёт. Не оставляйте рабочие потоки и разрешения семафора
 * в подвешенном состоянии.
 *
 * 9. ПОВРЕЖДЁННЫЕ ФАЙЛЫ И ЧАСТИЧНЫЙ ОТЧЁТ
 * Сделайте так, чтобы ошибка одного файла не отменяла обработку остальных файлов.
 * В итоговом результате отдельно храните список или число файлов, которые не удалось
 * обработать. Решите, что происходит при повреждённой строке: прекращается обработка
 * всего файла или пропускается только эта строка. Выберите один вариант и явно
 * зафиксируйте его в документации. Для полного запуска корректные файлы должны
 * давать полный отчёт, а ошибка должна быть видна пользователю.
 *
 * ИНВАРИАНТЫ, КОТОРЫЕ НУЖНО ДОКАЗАТЬ:
 * - каждая строка полного запуска обработана ровно один раз;
 * - для каждого URL requests = successful + errors;
 * - maxDuration <= totalDuration при наличии запросов;
 * - 0 <= activeFiles <= semaphoreLimit;
 * - после завершения анализа activeFiles равно нулю;
 * - один повреждённый файл не мешает обработке остальных;
 * - в программе нет дедлока.
 *
 * В доказательстве отсутствия дедлока укажите порядок захвата мониторов и
 * семафоров. Отдельно объясните, может ли поток ждать acquire(), удерживая
 * synchronized-монитор, и почему разрешение семафора возвращается при исключении.
 * Объясните, почему volatile нужен для флага остановки.
 *
 * НЕБОЛЬШИЕ ЭКСПЕРИМЕНТЫ ПОСЛЕ РЕАЛИЗАЦИИ:
 * - сравнить 1 и 4 рабочих потока;
 * - сравнить лимит семафора 1 и 4;
 * - сравнить глобальную блокировку и блокировки по URL;
 * - добавить одну повреждённую строку или один повреждённый файл и проверить,
 *   что остальные данные всё равно попадают в отчёт.
 * Эксперименты не требуют дополнительной архитектуры или новых классов.
 */
public class LogAnalysisAssignment {

    public record LogEntry(
            String method,
            String path,
            int status,
            long responseBytes,
            long durationMillis
    ) {}

    public record LogFile(Path path) {}

    public record PathStatistics(
            long requests,
            long successful,
            long errors,
            long responseBytes,
            long totalDurationMillis,
            long maxDurationMillis
    ) {}

    public record Report(
            long totalRequests,
            long successfulRequests,
            long errorRequests,
            long responseBytes,
            long maxDurationMillis,
            Map<String, PathStatistics> byPath,
            List<String> failedFiles,
            long processedFiles,
            long readLines,
            long validEntries,
            long corruptedEntries,
            long readErrors,
            int maxActiveFiles,
            int remainingActiveFiles,
            boolean stoppedEarly,
            long elapsedMillis
    ) {}

    /**
     * Возвращает отдельный итератор для чтения строк одного файла.
     *
     * ВАЖНО: Iterator<String> потоконебезопасен. Один экземпляр нельзя
     * одновременно читать из нескольких потоков. Для каждого потока нужен
     * отдельный вызов LogFileLines.iterator(path).
     */
    public static final class LogFileLines {
        private LogFileLines() {}

        public interface CloseableIterator extends Iterator<String>, AutoCloseable {
            @Override
            void close();
        }

        public static CloseableIterator iterator(Path path) {
            try {
                BufferedReader reader = Files.newBufferedReader(
                        path, StandardCharsets.UTF_8
                );

                return new CloseableIterator() {
                    private String nextLine = readerRead();
                    private boolean closed = false;

                    private String readerRead() {
                        try {
                            String line = reader.readLine();
                            if (line == null) {
                                closeReader();
                            }
                            return line;
                        } catch (IOException e) {
                            closeReader();
                            throw new RuntimeException("Cannot read " + path, e);
                        }
                    }

                    private void closeReader() {
                        if (!closed) {
                            closed = true;
                            try {
                                reader.close();
                            } catch (IOException e) {
                                throw new RuntimeException("Cannot close " + path, e);
                            }
                        }
                    }

                    @Override
                    public void close() {
                        closeReader();
                    }

                    @Override
                    public boolean hasNext() {
                        return nextLine != null;
                    }

                    @Override
                    public String next() {
                        if (nextLine == null) {
                            throw new NoSuchElementException();
                        }
                        String result = nextLine;
                        nextLine = readerRead();
                        return result;
                    }
                };
            } catch (IOException e) {
                throw new RuntimeException("Cannot open " + path, e);
            }
        }
    }

    /** Генерирует реальные текстовые файлы с детерминированными данными. */
    public static final class GenerateLogs {
        private static final String[] METHODS = {
                "GET", "POST", "PUT", "DELETE"
        };
        private static final String[] PATHS = {
                "/", "/index.html", "/login", "/api/users",
                "/api/orders", "/api/products", "/search", "/health"
        };
        private static final int[] STATUSES = {
                200, 200, 200, 201, 204,
                301, 400, 401, 404, 500
        };

        private GenerateLogs() {}

        public static void generate(
                Path outputDirectory,
                int fileCount,
                int linesPerFile
        ) throws IOException {
            if (fileCount < 0 || linesPerFile < 0) {
                throw new IllegalArgumentException("Counts must be non-negative");
            }

            Files.createDirectories(outputDirectory);
            Random random = new Random(42);

            for (int fileId = 0; fileId < fileCount; fileId++) {
                Path file = outputDirectory.resolve(
                        "access-%03d.log".formatted(fileId)
                );

                try (BufferedWriter writer = Files.newBufferedWriter(
                        file, StandardCharsets.UTF_8
                )) {
                    for (int line = 0; line < linesPerFile; line++) {
                        String method = METHODS[random.nextInt(METHODS.length)];
                        String path = PATHS[random.nextInt(PATHS.length)];
                        int status = STATUSES[random.nextInt(STATUSES.length)];
                        long responseBytes = 100L + random.nextInt(100_000);
                        long durationMillis = 1L + random.nextInt(500);

                        writer.write("%s %s %d %d %d%n".formatted(
                                method, path, status, responseBytes, durationMillis
                        ));
                    }
                }
            }
        }
    }


    //повреждённые строки пропускаются, остальные строки файла обрабатываются
    // успешные статусы 200–399, ошибочные 400–599 (допустимые статусы 100–599)
    public static LogEntry parseLine(String line) {
        if (line == null || line.isBlank()) {
            throw new IllegalArgumentException("Empty log line");
        }

        String[] parts = line.trim().split("\\s+");
        if (parts.length != 5) {
            throw new IllegalArgumentException("Expected 5 fields");
        }

        try {
            int status = Integer.parseInt(parts[2]);
            long bytes = Long.parseLong(parts[3]);
            long duration = Long.parseLong(parts[4]);

            if (status < 100 || status > 599 || bytes < 0 || duration < 0) {
                throw new IllegalArgumentException("Invalid values in line: " + line);
            }

            return new LogEntry(parts[0], parts[1], status, bytes, duration);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid number in line: " + line, e);
        }
    }

    private static class UrlStats {
        long requests;
        long successful;
        long errors;
        long responseBytes;
        long totalDuration;
        long maxDuration;

        void add(LogEntry entry) {
            requests++;
            if (entry.status() <= 399) {
                successful++;
            } else if (entry.status() >= 400) {
                errors++;
            }
            responseBytes += entry.responseBytes();
            totalDuration += entry.durationMillis();
            maxDuration = Math.max(maxDuration, entry.durationMillis());
        }

        PathStatistics getResult() {
            return new PathStatistics(
                    requests, successful, errors, responseBytes,
                    totalDuration, maxDuration
            );
        }
    }

    public static class StatsAccumulator {
        private final boolean globalLock;
        private final Object lock = new Object();
        private final ConcurrentHashMap<String, UrlStats> stats = new ConcurrentHashMap<>();

        public StatsAccumulator(boolean globalLock) {
            this.globalLock = globalLock;
        }

        public void add(LogEntry entry) {
            UrlStats urlStats = stats.computeIfAbsent(
                    entry.path(), key -> new UrlStats()
            );

            if (globalLock) {
                synchronized (lock) {
                    urlStats.add(entry);
                }
            } else {
                synchronized (urlStats) {
                    urlStats.add(entry);
                }
            }
        }

        private Map<String, PathStatistics> getResults() {
            Map<String, PathStatistics> result = new TreeMap<>();

            if (globalLock) {
                synchronized (lock) {
                    for (Map.Entry<String, UrlStats> entry : stats.entrySet()) {
                        result.put(entry.getKey(), entry.getValue().getResult());
                    }
                }
            } else {
                for (Map.Entry<String, UrlStats> entry : stats.entrySet()) {
                    synchronized (entry.getValue()) {
                        result.put(entry.getKey(), entry.getValue().getResult());
                    }
                }
            }
            return result;
        }

        public Report toReport(
                List<String> failedFiles,
                long processedFiles,
                long readLines,
                long validEntries,
                long corruptedEntries,
                long readErrors,
                int maxActiveFiles,
                int remainingActiveFiles,
                boolean stoppedEarly,
                long elapsedMillis
        ) {
            Map<String, PathStatistics> byPath = getResults();
            long requests = 0;
            long successful = 0;
            long errors = 0;
            long bytes = 0;
            long maxDuration = 0;

            for (PathStatistics value : byPath.values()) {
                requests += value.requests();
                successful += value.successful();
                errors += value.errors();
                bytes += value.responseBytes();
                maxDuration = Math.max(maxDuration, value.maxDurationMillis());
            }

            return new Report(
                    requests, successful, errors, bytes, maxDuration,
                    byPath, List.copyOf(failedFiles), processedFiles,
                    readLines, validEntries, corruptedEntries, readErrors,
                    maxActiveFiles, remainingActiveFiles, stoppedEarly, elapsedMillis
            );
        }
    }

    public static Report analyzeSequential(List<LogFile> files) {
        Instant start = Instant.now();
        StatsAccumulator accumulator = new StatsAccumulator(false);
        List<String> failedFiles = new ArrayList<>();
        long processed = 0;
        long lines = 0;
        long valid = 0;
        long corrupted = 0;
        long readErrors = 0;

        for (LogFile file : files) {
            try (LogFileLines.CloseableIterator iterator =
                         LogFileLines.iterator(file.path())) {
                while (iterator.hasNext()) {
                    String line = iterator.next();
                    lines++;
                    try {
                        accumulator.add(parseLine(line));
                        valid++;
                    } catch (IllegalArgumentException e) {
                        corrupted++;
                    }
                }
                processed++;
            } catch (RuntimeException e) {
                readErrors++;
                failedFiles.add(file.path() + ": " + e.getMessage());
            }
        }

        return accumulator.toReport(
                failedFiles, processed, lines, valid, corrupted, readErrors,
                files.isEmpty() ? 0 : 1, 0, false,
                Duration.between(start, Instant.now()).toMillis()
        );
    }

    public static class ParallelAnalyzer {
        private final int threads;
        private final int permits;
        private final boolean globalLock;

        private final AtomicLong processedFiles = new AtomicLong();
        private final AtomicLong readLines = new AtomicLong();
        private final AtomicLong validEntries = new AtomicLong();
        private final AtomicLong corruptedEntries = new AtomicLong();
        private final AtomicLong readErrors = new AtomicLong();
        private final AtomicInteger activeFiles = new AtomicInteger();
        private final AtomicInteger maxActiveFiles = new AtomicInteger();
        private final List<String> failedFiles =
                Collections.synchronizedList(new ArrayList<>());

        private volatile boolean stopRequested = false;

        public ParallelAnalyzer(int threads, int permits, boolean globalLock) {
            if (threads <= 0 || permits <= 0) {
                throw new IllegalArgumentException("threads and permits must be positive");
            }
            this.threads = threads;
            this.permits = permits;
            this.globalLock = globalLock;
        }

        public void stop() {
            stopRequested = true;
        }

        private void updateMaxActive(int current) {
            int oldValue;
            do {
                oldValue = maxActiveFiles.get();
                if (current <= oldValue) {
                    return;
                }
            } while (!maxActiveFiles.compareAndSet(oldValue, current));
        }

        public Report analyze(List<LogFile> files) {
            Instant start = Instant.now();
            StatsAccumulator accumulator = new StatsAccumulator(globalLock);
            Semaphore semaphore = new Semaphore(permits);
            CountDownLatch latch = new CountDownLatch(files.size());
            ExecutorService executor = Executors.newFixedThreadPool(threads);

            for (LogFile file : files) {
                executor.submit(() -> {
                    boolean acquired = false;
                    boolean active = false;
                    boolean completedFile = false;

                    try {
                        if (stopRequested) {
                            return;
                        }

                        semaphore.acquire();
                        acquired = true;

                        if (stopRequested) {
                            return;
                        }

                        int current = activeFiles.incrementAndGet();
                        active = true;
                        updateMaxActive(current);

                        try (LogFileLines.CloseableIterator iterator =
                                     LogFileLines.iterator(file.path())) {
                            while (!stopRequested && iterator.hasNext()) {
                                String line = iterator.next();
                                readLines.incrementAndGet();

                                if (stopRequested) {
                                    break;
                                }

                                try {
                                    accumulator.add(parseLine(line));
                                    validEntries.incrementAndGet();
                                } catch (IllegalArgumentException e) {
                                    corruptedEntries.incrementAndGet();
                                }
                            }
                            completedFile = !stopRequested && !iterator.hasNext();
                        }

                        if (completedFile) {
                            processedFiles.incrementAndGet();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        readErrors.incrementAndGet();
                        failedFiles.add(file.path() + ": interrupted");
                    } catch (RuntimeException e) {
                        readErrors.incrementAndGet();
                        failedFiles.add(file.path() + ": " + e.getMessage());
                    } finally {
                        if (active) {
                            activeFiles.decrementAndGet();
                        }
                        if (acquired) {
                            semaphore.release();
                        }
                        latch.countDown();
                    }
                });
            }

            executor.shutdown();

            boolean interrupted = false;
            try {
                latch.await();
            } catch (InterruptedException e) {
                interrupted = true;
                stopRequested = true;
                executor.shutdownNow();
            }

            if (stopRequested) {
                executor.shutdownNow();
            }

            while (!executor.isTerminated()) {
                try {
                    executor.awaitTermination(1, TimeUnit.DAYS);
                } catch (InterruptedException e) {
                    interrupted = true;
                    stopRequested = true;
                    executor.shutdownNow();
                }
            }

            if (interrupted) {
                Thread.currentThread().interrupt();
            }

            List<String> failures;
            synchronized (failedFiles) {
                failures = new ArrayList<>(failedFiles);
            }

            return accumulator.toReport(
                    failures,
                    processedFiles.get(),
                    readLines.get(),
                    validEntries.get(),
                    corruptedEntries.get(),
                    readErrors.get(),
                    maxActiveFiles.get(),
                    activeFiles.get(),
                    stopRequested,
                    Duration.between(start, Instant.now()).toMillis()
            );
        }
    }

    /**
     * Проверяет генератор и чтение строк без участия студенческого анализатора.
     */
    private static void selfCheck() throws IOException {
        Path directory = Files.createTempDirectory("log-assignment-");
        GenerateLogs.generate(directory, 3, 7);

        int files = 0;
        int lines = 0;

        try (var paths = Files.list(directory)) {
            for (Path path : paths.toList()) {
                files++;
                try (LogFileLines.CloseableIterator iterator =
                             LogFileLines.iterator(path)) {
                    while (iterator.hasNext()) {
                        String line = iterator.next();
                        String[] fields = line.trim().split("\\s+");
                        if (fields.length != 5) {
                            throw new AssertionError("Unexpected line: " + line);
                        }
                        Integer.parseInt(fields[2]);
                        Long.parseLong(fields[3]);
                        Long.parseLong(fields[4]);
                        lines++;
                    }
                }
            }
        }

        if (files != 3 || lines != 21) {
            throw new AssertionError(
                    "Expected 3 files and 21 lines, got "
                            + files + " files and " + lines + " lines"
            );
        }

        System.out.println(
                "OK: generated " + files + " files and read " + lines + " lines"
        );
    }

    private static void demo(Path directory) throws IOException {
        List<LogFile> files;
        try (var paths = Files.list(directory)) {
            files = paths
                    .filter(Files::isRegularFile)
                    .sorted(Comparator.comparing(Path::toString))
                    .map(LogFile::new)
                    .toList();
        }

        Report sequential = analyzeSequential(files);
        Report parallel = new ParallelAnalyzer(4, 2, false).analyze(files);

        System.out.println("Последовательная обработка файлов, количество запросов: " + sequential.totalRequests()
                + ", bytes: " + sequential.responseBytes());
        System.out.println("Время выполнения(мс): " + sequential.elapsedMillis());
        System.out.println("Статистика");
        sequential.byPath().forEach((path, stats) -> System.out.printf(
                "%-15s | количество запросов=%-5d ok=%-5d err=%-5d bytes=%-9d%n",
                path,
                stats.requests(),
                stats.successful(),
                stats.errors(),
                stats.responseBytes(),
                stats.totalDurationMillis(),
                stats.maxDurationMillis()
        ));

        System.out.println();
        System.out.println("Параллельная обработка файлов, количество запросов:   " + parallel.totalRequests()
                + ", bytes: " + parallel.responseBytes()
                + ", maxActive: " + parallel.maxActiveFiles()
                + ", activeLeft: " + parallel.remainingActiveFiles()
                + ", failedFiles: " + parallel.failedFiles().size());
        System.out.println("Время выполнения(мс): " + parallel.elapsedMillis());
        System.out.println("Статистика");
        parallel.byPath().forEach((path, stats) -> System.out.printf(
                "%-15s | количество запросов=%-5d ok=%-5d err=%-5d bytes=%-9d%n",
                path,
                stats.requests(),
                stats.successful(),
                stats.errors(),
                stats.responseBytes(),
                stats.totalDurationMillis(),
                stats.maxDurationMillis()
        ));
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("generate")) {
            Path directory = Path.of(
                    args.length > 1 ? args[1] : "logs"
            );
            int fileCount = args.length > 2
                    ? Integer.parseInt(args[2])
                    : 20;
            int linesPerFile = args.length > 3
                    ? Integer.parseInt(args[3])
                    : 1_000;

            GenerateLogs.generate(directory, fileCount, linesPerFile);

            System.out.println(
                    "Generated " + fileCount + " files in " + directory
            );
            return;
        }

        if (args.length > 0 && args[0].equals("check")) {
            selfCheck();
            return;
        }

        if (args.length > 0 && args[0].equals("demo")) {
            demo(Path.of(args.length > 1 ? args[1] : "logs"));
            return;
        }

        System.out.println("Usage: java LogAnalysisAssignment generate <directory> <files> <lines>");
        System.out.println("java LogAnalysisAssignment check");
        System.out.println("java LogAnalysisAssignment demo <directory>");
    }
}