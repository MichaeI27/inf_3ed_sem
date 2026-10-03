#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>

#define MAX_STRINGS 100
#define MAX_LENGTH 1000
#define CHUNK_SIZE 64

void reverse_words_in_string(char **words, int count);
void reverse_letters_in_word(char *word);
void invert_word_case(char *word);
char** read_string(int *word_count);

int main() {
    char **all_strings[MAX_STRINGS];  // массив указателей на массивы слов
    int all_word_counts[MAX_STRINGS]; // количество слов в каждой строке
    int lines_count = 0;
    int word_count;
    char **words;

    printf("Write lines, for end programm write '0 0':\n");

    // Читаем строки до тех пор, пока не встретим "0 0"
    while (lines_count < MAX_STRINGS) {
        words = read_string(&word_count);

        if (words == NULL) {
            break; // конец ввода
        }

        // Проверяем условие завершения: два нуля подряд
        if (word_count == 2 && strcmp(words[0], "0") == 0 && strcmp(words[1], "0") == 0) {
            // Освобождаем память для этой строки
            for (int j = 0; j < word_count; j++) {
                free(words[j]);
            }
            free(words);
            break;
        }

        // Сохраняем строку
        all_strings[lines_count] = words;
        all_word_counts[lines_count] = word_count;
        lines_count++;
    }

    // Обрабатываем все строки
    printf("\nResult:\n");
    for (int i = 0; i < lines_count; i++) {
        // Инвертируем регистр букв в каждом слове
        for (int j = 0; j < all_word_counts[i]; j++) {
            invert_word_case(all_strings[i][j]);
            // Переворачиваем буквы в слове
            reverse_letters_in_word(all_strings[i][j]);
        }

        // Переворачиваем порядок слов в строке
        reverse_words_in_string(all_strings[i], all_word_counts[i]);

        // Выводим результат
        for (int j = 0; j < all_word_counts[i]; j++) {
            printf("%s", all_strings[i][j]);
            if (j < all_word_counts[i] - 1) {
                printf(" ");
            }
        }
        printf("\n");
    }

    // Освобождаем всю память
    for (int i = 0; i < lines_count; i++) {
        for (int j = 0; j < all_word_counts[i]; j++) {
            free(all_strings[i][j]);
        }
        free(all_strings[i]);
    }

    return 0;
}

// Функция для переворачивания порядка слов в строке
void reverse_words_in_string(char **words, int count) {
    char *temp;
    for (int i = 0; i < count / 2; i++) {
        temp = words[i];
        words[i] = words[count - 1 - i];
        words[count - 1 - i] = temp;
    }
}

// Функция для переворачивания букв в слове
void reverse_letters_in_word(char *word) {
    int length = strlen(word);
    char temp;
    for (int i = 0; i < length / 2; i++) {
        temp = word[i];
        word[i] = word[length - 1 - i];
        word[length - 1 - i] = temp;
    }
}

// Функция для инвертирования регистра букв в слове
void invert_word_case(char *word) {
    for (int i = 0; word[i] != '\0'; i++) {
        if (islower(word[i])) {
            word[i] = toupper(word[i]);
        } else if (isupper(word[i])) {
            word[i] = tolower(word[i]);
        }
    }
}

// Функция для чтения строки и разбиения на слова
char** read_string(int *word_count) {
    *word_count = 0;

    // 1. Динамическое чтение строки произвольной длины
    char *str1 = NULL;
    int capacity = 0;
    int length = 0;
    int ch;

    while ((ch = getchar()) != '\n' && ch != EOF) {
        if (length + 1 >= capacity) {
            capacity += CHUNK_SIZE;
            char *temp = realloc(str1, capacity);
            if (!temp) {
                free(str1);
                return NULL;
            }
            str1 = temp;
        }
        str1[length++] = (char)ch;
    }

    // Если ничего не ввели и наткнулись на конец потока
    if (length == 0 && ch == EOF) {
        free(str1);
        return NULL;
    }

    // Завершаем строку нулевым символом
    if (str1) {
        str1[length] = '\0';
    } else {
        // Если строка пустая (сразу нажали Enter), выделим под нее 1 байт
        str1 = calloc(1, 1);
    }

    // 2. Разбиение динамической строки на динамический массив слов
    char **words = NULL;
    int words_count = 0;

    char *token = strtok(str1, " ");
    while (token != NULL) {
        // Расширяем массив указателей на слова
        char **temp_words = realloc(words, (words_count + 1) * sizeof(char *));
        if (!temp_words) {
            // В случае ошибки освобождаем всё, что успели выделить
            for (int i = 0; i < words_count; i++) free(words[i]);
            free(words);
            free(str1);
            return NULL;
        }
        words = temp_words;

        // Выделяем память под конкретное слово и копируем его
        words[words_count] = malloc(strlen(token) + 1);
        if (!words[words_count]) {
            for (int i = 0; i < words_count; i++) free(words[i]);
            free(words);
            free(str1);
            return NULL;
        }
        strcpy(words[words_count], token);
        words_count++;

        token = strtok(NULL, " ");
    }

    // Исходная динамическая строка больше не нужна, так как слова скопированы
    free(str1);

    *word_count = words_count;
    return words;
}
