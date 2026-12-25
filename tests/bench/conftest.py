import sys

# deploy/ is scanned as text by tests/deploy/test_deploy.py, so importing the stub must leave no .pyc there.
sys.dont_write_bytecode = True
