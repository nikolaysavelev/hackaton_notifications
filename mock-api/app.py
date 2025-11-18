from flask import Flask, request, jsonify
import logging

# Настройка логирования
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

app = Flask(__name__)

TEMPLATES = {
    "email": [
        {
            "recipients": ["user1@example.com", "user2@example.com"],
            "template": "Transaction {transaction_id} from {sender_account} to {receiver_account} at {timestamp}"
        },
        {
            "recipients": ["admin@example.com"],
            "template": "Suspicious transaction from {sender_account} in {location}"
        }
    ],
    "telegram": [
        {
            "recipients": ["408164860", "772739872"],
            "template": "💰 Transaction {transaction_id}\nFrom: {sender_account}\nTo: {receiver_account}\nAmount: {amount}"
        }
    ]
}

@app.route('/notification', methods=['GET'])
def get_notification():
    channel = request.args.get('channel')
    logger.info(f"Received request for notification templates, channel: {channel}")
    
    if channel not in TEMPLATES:
        logger.warning(f"Invalid channel requested: {channel}")
        return jsonify({"error": "Invalid channel"}), 400
    
    logger.info(f"Returning {len(TEMPLATES[channel])} templates for channel: {channel}")
    return jsonify(TEMPLATES[channel])

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)