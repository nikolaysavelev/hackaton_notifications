import json
import os
import asyncio
from aiokafka import AIOKafkaConsumer
import aiohttp
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class TelegramSender:
    def __init__(self):
        self.kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.kafka_topic = os.getenv('KAFKA_TOPIC', 'transactions')
        self.mock_api_url = os.getenv('MOCK_API_URL', 'http://mock-api:5000/notification')
        self.bot_token = os.getenv('TELEGRAM_BOT_TOKEN', 'mock-token')
        self.templates = []
        self.session = None
        
    async def init_session(self):
        """Инициализация aiohttp сессии"""
        if self.session is None or self.session.closed:
            self.session = aiohttp.ClientSession()
        
    async def close_session(self):
        """Закрытие aiohttp сессии"""
        if self.session and not self.session.closed:
            await self.session.close()
         
    async def fetch_templates(self):
        """Получение шаблонов из mock API"""
        await self.init_session()
        try:
            async with self.session.get(f"{self.mock_api_url}?channel=telegram") as response:
                if response.status == 200:
                    self.templates = await response.json()
                    logger.info(f"Loaded {len(self.templates)} telegram templates")
                else:
                    logger.error(f"Failed to fetch templates: {response.status}")
        except Exception as e:
            logger.error(f"Error fetching templates: {e}")
    
    def format_message(self, template, event):
        """Форматирование сообщения на основе события"""
        try:
            formatted = template
            for key, value in event.items():
                placeholder = f"{{{key}}}"
                if placeholder in formatted:
                    if value is None:
                        formatted = formatted.replace(placeholder, "*Значения нет в транзакции*")
                    else:
                        formatted = formatted.replace(placeholder, str(value))
            return formatted
        except Exception as e:
            logger.error(f"Error formatting message: {e}")
            return None
    
    async def send_telegram_message(self, chat_id, message):
        """Отправка сообщения в Telegram"""
        try:
            # В реальном приложении здесь будет вызов Telegram Bot API
            url = f"https://api.telegram.org/bot{self.bot_token}/sendMessage"
            data = {"chat_id": chat_id, "text": message}
            async with self.session.post(url, json=data) as response:
                if response.status == 200:
                    logger.info(f"Telegram message sent to {chat_id}")
                    return True
                else:
                    logger.error(f"Failed to send telegram message to {chat_id}: {response.status}")
                    return False
        except Exception as e:
            logger.error(f"Failed to send telegram message to {chat_id}: {e}")
            return False
    
    async def process_event(self, event):
        """Обработка события из Kafka"""
        logger.info(f"Processing event: {event}")
        
        for template_info in self.templates:
            recipients = template_info['recipients']
            template = template_info['template']
            
            # Проверяем, есть ли атрибуты из шаблона в событии
            template_attrs = [word.strip('{}') for word in template.split() if word.startswith('{')]
            has_matching_attrs = any(attr in event for attr in template_attrs)
            
            if has_matching_attrs:
                message = self.format_message(template, event)
                if message:
                    for recipient in recipients:
                        await self.send_telegram_message(recipient, message)
    
    async def consume_events(self):
        """Потребление событий из Kafka"""
        await self.fetch_templates()
        
        consumer = AIOKafkaConsumer(
            self.kafka_topic,
            bootstrap_servers=self.kafka_bootstrap,
            group_id="telegram-sender-group",
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        await consumer.start()
        logger.info("Telegram sender started consuming events")
        
        try:
            async for msg in consumer:
                await self.process_event(msg.value)
        finally:
            await consumer.stop()
            await self.close_session()

async def main():
    sender = TelegramSender()
    await sender.consume_events()

if __name__ == '__main__':
    asyncio.run(main())