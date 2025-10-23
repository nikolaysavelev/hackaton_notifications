from flask import Flask, request, jsonify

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
    if channel not in TEMPLATES:
        return jsonify({"error": "Invalid channel"}), 400
    
    return jsonify(TEMPLATES[channel])

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)