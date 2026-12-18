# Dependencies Conflict Management for Google Ads

## Purpose

- Installing or running Python libraries with an unsupported Python version may cause pip install errors or silent incompatibilities

---

## Install required libraries

### Windows

- Multiple Python versions can and should coexist on the same machine, especially for local development.

- Explicitly choose the correct Python interpreter if multiple versions were installed

- Create a Python virtual environment using Python 3.13 interpreter when run from the root folder
```bash
& "C:\Users\ADMIN\AppData\Local\Programs\Python\Python313\python.exe" -m venv venv
```

- Verify Python Interpreter in VS Code by opening the Command Palette `Command + Shift + P` then select `Python: Select Interpreter`

- Activate Python virtual environment and check `(venv)` in the terminal
```bash
venv/scripts/activate
```

- Verify Python virtual environment and check Python Interpreter version
```bash
python --version
```

---

### MacOS

- Multiple Python versions can and should coexist on the same machine, especially for local development.

- Explicitly choose the correct Python interpreter if multiple versions were installed

- Install Python 3.13.x on MacOS with Homebrew
```bash
brew install python@3.13
```

- Verify all installed Python versions:
```bash
which -a python3
```

- Verify Python 3.13 is available:
```bash
python3.13 --version
```

- Create a Python virtual environment using the Python 3.13 interpreter from the project root directory:
```bash
python3.13 -m venv venv
```

- Verify the virtual environment was created:
```bash
ls venv
```

- Activate the virtual environment and check `(venv)` in the terminal
```bash
source venv/bin/activate
```

- Verify the active Python interpreter:
```bash
which python
```

- Verify Python Interpreter in VS Code by opening the Command Palette `Command + Shift + P` then select `Python: Select Interpreter` and choose 
```bash
./venv/bin/python
```

---

## Use pip-tools to render exact libraries version

- Edit `base.in` to change dependencies instead `.txt` files manually to avoid conflict

- Every direct dependency in `base.in` is pinned with `==` (including `dbt-core`) so each Docker build resolves the same direct versions; `base.txt` is not committed and transitive dependencies may still change within allowed ranges

- `google-ads` decides the Google Ads API version (`31.0.0` uses API `v24`); upgrade it before Google sunsets that API version and re-check GAQL fields and error codes in the extract files

### Upgrade google-ads manually

- Check the Google Ads API sunset schedule and pick a `google-ads` release whose default API version is still supported

- Update the pinned version and the comment above it in `requirements/base.in`, then compile and install
```bash
pip-compile requirements/base.in -o requirements/base.txt
pip install -r requirements/base.txt
```

- Check the default API version bundled in the new SDK
```bash
python -c "from google.ads.googleads import client; print(client._DEFAULT_VERSION)"
```

- Check every error field and enum used in `etl/extract_campaign_insights.py` and `etl/extract_campaign_metadata.py` still exists in `ErrorCode`, `QuotaErrorEnum` and `InternalErrorEnum` of the new API version

- Run each GAQL query of the extract files in Google Ads Query Builder or a test account before deploying

- Add a row to the intervention log in `CLAUDE.md` with the old and new SDK and API versions

- Install `pip-tools` with pip
```bash
pip install pip-tools
```

- Compile `base.in` requirements
```bash
pip-compile requirements/base.in -o requirements/base.txt
```

- Install exact libraries version
```bash
pip install -r requirements/base.txt
```

- Check installed packages
```bash
pip list
```

- Check dependency tree
```bash
pip freeze
```