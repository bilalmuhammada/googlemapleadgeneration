from flask import Flask, render_template, request, jsonify, Response, stream_with_context
from scraper import search_leads
import os
import json

app = Flask(__name__)

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/search', methods=['POST'])
def search_endpoint():
    data = request.get_json()
    city = data.get('city')
    category = data.get('category')
    
    if not city or not category:
        return jsonify({"error": "City and Category are required"}), 400
        
    query = f"{category} in {city}"
    
    def generate():
        # Stream results as they come in
        try:
            for lead in search_leads(query):
                yield json.dumps(lead) + "\n"

        except Exception as e:
            yield json.dumps({"error": str(e)}) + "\n"

    return Response(stream_with_context(generate()), mimetype='application/x-ndjson')

if __name__ == '__main__':
    app.run(debug=True, port=5001)
