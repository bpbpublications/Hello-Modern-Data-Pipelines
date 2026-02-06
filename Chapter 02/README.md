# Word Count Example (Chapter 2: Data Engineering Essentials)

This example demonstrates a basic PySpark application to read a text file, count the frequency of each word, and write the results to a CSV file.

---

## Setup Instructions

Follow these steps to set up your environment and run the code:

### 1. Ensure Python and pip are installed
First, verify that Python and pip are installed on your system:
```bash
python --version
pip --version
```
Windows/Linux: Python usually comes with pip pre-installed.
MacOS (using Homebrew): If Python is not installed, install it using
```bash
brew install python@3.12
```

### 2. Create a virtual environment

```bash
python -m venv venv
```
This will create a folder named venv/ containing your isolated Python environment.

### 3. Activate the virtual environment
#### On Windows:
```bash
venv\Scripts\activate
```
#### On macOS/Linux:
```bash
source venv/bin/activate
```
You should see the (venv) prefix in your terminal indicating the environment is active.

### 4. (Optional) Upgrade pip
Before installing dependencies, it is recommended to upgrade pip to the latest version to ensure smooth package installation:
```bash
python -m pip install --upgrade pip
```
#### On MacOs: Install Pip inside Virtual Environment
```bash
curl https://bootstrap.pypa.io/get-pip.py -o get-pip.py
python get-pip.py
```
Then check:
```bash
pip --version
```
### 5. Install dependencies
```bash
pip install -r requirements.txt
```
This will install PySpark and any other required packages.

### 6. Run the PySpark application
```bash
python word_count.py
```
After successful execution, the output will be saved in the output_data/ folder as CSV files.

### 7. Deactivate the virtual environment
Once you are done, deactivate the virtual environment by running:
```bash
deactivate
```
This will return your terminal to the system Python environment.
