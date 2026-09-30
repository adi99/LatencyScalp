import os
import tempfile

# main.py attaches a file handler to Config.LOG_FILE when it is imported. Point
# it at a throwaway directory before any test imports config or main, so test
# runs never write into the bot's real log. load_dotenv does not override
# variables that are already set, so this wins over LOG_FILE in .env.
os.environ["LOG_FILE"] = os.path.join(tempfile.mkdtemp(prefix="latencyscalp-test-logs-"), "bot.log")
