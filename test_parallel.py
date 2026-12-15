import os
from dotenv import load_dotenv

load_dotenv()

key = os.getenv("PARALLEL_API_KEY")

if key:
    print("PARALLEL_API_KEY loaded successfully.")
else:
    print("PARALLEL_API_KEY was not found.")