import os
import time
from threading import Thread
from multiprocessing import Process, Queue, current_process
from queue import Empty

def search_keywords_in_file(filepath, keywords):
    """
    Шукає ключові слова у файлі та повертає список знайдених ключових слів.
    """
    found = []
    try:
        with open(filepath, 'r', encoding='utf-8') as f:
            text = f.read().lower()
            for kw in keywords:
                if kw.lower() in text:
                    found.append(kw)
    except Exception as e:
        print(f"Помилка при читанні файлу {filepath}: {e}")
    return found

# Завдання 1) Багатопотоковість
def thread_worker(file_list, keywords, results):
    """
    Пошук ключових слів у файлах, які виділені потоку.
    """
    for filepath in file_list:
        found_words = search_keywords_in_file(filepath, keywords)
        for word in found_words:
            if word not in results:
                results[word] = []
            results[word].append(filepath)

def run_threading(files, keywords, num_threads=4):
    # Розподіл файлів між потоками
    chunks = [files[i::num_threads] for i in range(num_threads)]

    threads = []
    results_list = [{} for _ in range(num_threads)]  # Кожен потік має свій словник результатів

    start_time = time.time()
    
    for i in range(num_threads):
        t = Thread(target=thread_worker, args=(chunks[i], keywords, results_list[i]))
        threads.append(t)
        t.start()

    for t in threads:
        t.join()
    elapsed = time.time() - start_time

    # Об’єднання результатів з усіх потоків
    final_results = {}
    for res in results_list:
        for k, v in res.items():
            if k not in final_results:
                final_results[k] = []
            final_results[k].extend(v)

    # Прибирання дублікатів
    for k in final_results:
        final_results[k] = list(set(final_results[k]))

    return final_results, elapsed


# Завдання 2) Багатопроцесність
def process_worker(file_list, keywords, q):
    """
    Пошук ключових слів у файлах для процесу.
    """
    local_results = {}
    for filepath in file_list:
        found_words = search_keywords_in_file(filepath, keywords)
        for word in found_words:
            if word not in local_results:
                local_results[word] = []
            local_results[word].append(filepath)

    q.put(local_results)  


def run_multiprocessing(files, keywords, num_processes=4):
    chunks = [files[i::num_processes] for i in range(num_processes)]
    q = Queue()
    processes = []

    start_time = time.time()
    for i in range(num_processes):
        p = Process(target=process_worker, args=(chunks[i], keywords, q))
        processes.append(p)
        p.start()

    for p in processes:
        p.join()
    elapsed = time.time() - start_time

    # Збір результатів з черги
    final_results = {}
    while True:
        try:
            res = q.get_nowait()
        except Empty:
            break
        for k, v in res.items():
            if k not in final_results:
                final_results[k] = []
            final_results[k].extend(v)

    # Прибирання дублікатів
    for k in final_results:
        final_results[k] = list(set(final_results[k]))

    return final_results, elapsed


if __name__ == "__main__":
    directory = "texts"
    keywords = ["Python", "threading", "multiprocessing", "program", "concurrency", "process", "threads"]

    # Збір списку текстових файлів із розширенням .txt
    all_files = []
    for root, dirs, files in os.walk(directory):
        for file in files:
            if file.endswith(".txt"):
                all_files.append(os.path.join(root, file))

    print(f"Знайдено файлів: {len(all_files)}")

    # Запуск багатопотокового пошуку
    results_thread, time_thread = run_threading(all_files, keywords, num_threads=4)
    print(f"\n--- Багатопотоковий підхід ---")
    print(f"Час виконання: {time_thread:.3f} сек")
    print("Результати пошуку:")
    for kw, files in results_thread.items():
        print(f"'{kw}': {files}")

    # Запуск багатопроцесорного пошуку
    results_proc, time_proc = run_multiprocessing(all_files, keywords, num_processes=4)
    print(f"\n--- Багатопроцесорний підхід ---")
    print(f"Час виконання: {time_proc:.3f} сек")
    print("Результати пошуку:")
    for kw, files in results_proc.items():
        print(f"'{kw}': {files}")