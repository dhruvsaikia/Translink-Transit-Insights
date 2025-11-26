# config.py
from dotenv import load_dotenv
import os

# Load the .env file
load_dotenv()

TRANSLINK_API_KEY = os.getenv("TRANSLINK_API_KEY")
BASE_URL = os.getenv("BASE_URL")
