"""Класс логирования"""

import logging
from logging.handlers import RotatingFileHandler

from settings import FILE_LOG


class Logger:
    """Класс для логирования сообщений"""

    def __init__(self):
        # Создание логгера
        self.logger = logging.getLogger("krs_logger")
        # Установка уровня логирования
        self.logger.setLevel(logging.INFO)

        self.logger.handlers.clear()
        # Установка форматов логов
        formatter = logging.Formatter(
            fmt='%(asctime)s - %(name)s - [%(levelname)s] - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        # Определение обработчика вывода логов в файл
        # file_handler = logging.FileHandler(filename="krs_log.log", encoding='utf-8')
        # Настраивается ротация файлов логов по размеру
        file_handler = RotatingFileHandler(
            filename=FILE_LOG,
            maxBytes=1024 * 1024,
            backupCount=5,
            encoding='utf-8'
        )
        # Установка формата для обработчика
        file_handler.setFormatter(formatter)
        # Добавление обработчика к логгеру
        self.logger.addHandler(file_handler)

    def log_info(self, message):
        self.logger.info(message)

    def log_error(self, message):
        self.logger.error(message)

    def log_warning(self, message):
        self.logger.warning(message)

    def log_debug(self, message):
        self.logger.debug(message)
