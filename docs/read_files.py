import os

def merge_files_to_md(source_folder, output_file_path):
    # Получаем абсолютный путь к итоговому файлу, чтобы скрипт случайно не прочитал его самого
    abs_output_path = os.path.abspath(output_file_path)
    
    with open(output_file_path, 'w', encoding='utf-8') as outfile:
        # os.walk рекурсивно обходит все папки и подпапки
        for root, dirs, files in os.walk(source_folder):
            for file in files:
                file_path = os.path.join(root, file)
                
                # Пропускаем сам выходной файл, если он создается в этой же папке
                if os.path.abspath(file_path) == abs_output_path:
                    continue
                
                try:
                    # Открываем исходный файл для чтения
                    # errors='ignore' поможет пропустить бинарные символы, если попадутся нетекстовые файлы
                    with open(file_path, 'r', encoding='utf-8', errors='ignore') as infile:
                        content = infile.read()
                        
                        # Записываем заголовок (путь к файлу)
                        outfile.write(f"# Файл: {file_path}\n\n")
                        
                        # Помещаем содержимое в блок кода, чтобы сохранить форматирование
                        outfile.write("```\n")
                        outfile.write(content)
                        outfile.write("\n```\n\n")
                        outfile.write("-" * 40 + "\n\n") # Разделитель
                        
                        print(f"Успешно добавлен: {file_path}")
                        
                except Exception as e:
                    print(f"Ошибка при чтении файла {file_path}: {e}")

# === НАСТРОЙКИ ===
# Укажите путь к папке, которую нужно прочитать ('.' означает текущую папку)
source_directory = '.' 

# Укажите имя итогового файла
output_filename = 'result.md'

# Запуск
merge_files_to_md(source_directory, output_filename)
print(f"\nГотово! Все файлы объединены в {output_filename}")