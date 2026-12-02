#!/bin/bash

# Setup script for Kalshi Latency Bot

echo "Setting up Kalshi Latency Bot..."

# Create virtual environment
python3 -m venv venv

# Activate virtual environment
source venv/bin/activate

# Install dependencies
pip install --upgrade pip
pip install -r requirements.txt

# Create necessary directories
mkdir -p logs
mkdir -p data

# Copy environment file
if [ ! -f .env ]; then
    cp .env.example .env
    echo "Created .env file. Please edit it with your API keys."
fi

echo "Setup complete!"
echo ""
echo "Next steps:"
echo "1. Edit .env with your API keys"
echo "2. Place your Kalshi private key as kalshi-private-key.pem"
echo "3. Verify the ledger and implementation: python scripts/verify_implementation.py"
echo "4. Test connections: python scripts/check_connection.py"
echo "5. Run: python main.py"
