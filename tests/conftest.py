import os
import tempfile

# main.py attaches a file handler to Config.LOG_FILE when it is imported. Point
# it at a throwaway directory before any test imports config or main, so test
# runs never write into the bot's real log. load_dotenv does not override
# variables that are already set, so this wins over LOG_FILE in .env.
os.environ["LOG_FILE"] = os.path.join(tempfile.mkdtemp(prefix="latencyscalp-test-logs-"), "bot.log")

# Tests must see the code defaults, not a developer's local .env (credentials,
# betfair-odds enforce mode, risk limits). config.py imports load_dotenv by
# name, so patching it here, before any test imports config, keeps the project
# .env out of every test run. CI has no .env, so this matches CI behavior.
import dotenv  # noqa: E402

# Constructing the bot reads the Pinnodds plan over the network; tests opt in.
os.environ.setdefault("PINNODDS_PLAN_DETECTION", "false")

dotenv.load_dotenv = lambda *args, **kwargs: False
