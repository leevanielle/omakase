import os
import sys
import uuid
import pandas as pd
import numpy as np
import pytest
from datetime import datetime

# Add parent directory to path to allow imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))

from flows.time_trackers_import import validate_and_correct_csv

os.environ['CURRENT_ENV'] = 'omakase_alpha' # use alpha environment for this test, to run the LLM

@pytest.fixture
def df_sample_task():
    return pd.DataFrame({
        "Date Column": ["01/01/2024"],
        "Task": ["Test Task"],
        "Task Internal ID": [""],
        "Task Description": ["yeaa some really compelx task bwhith a lot of typso"],
        "Time Entry Notes": ["noteasdfa  about this"],
        "Hours": [1.5],
        "Client Internal ID": ["012ew34"],
        "Client Name": ["clienata name"],
        "Project Internal ID": [str(uuid.uuid4())],
        "Project Title": ["prjoaect naeme"]
    })

@pytest.fixture
def df_invalid_hours():
    return pd.DataFrame({
        "Date Column": ["01/01/2024"],
        "Task": ["Test Task"],
        "Task Internal ID": [""],
        "Task Description": ["desc"],
        "Time Entry Notes": ["note"],
        "Hours": ["one hour"],  # Invalid hours
        "Client Internal ID": ["clientid"],
        "Client Name": ["Client"],
        "Project Internal ID": [str(uuid.uuid4())],
        "Project Title": ["Project"]
    })

@pytest.fixture
def df_invalid_date():
    return pd.DataFrame({
        "Date Column": ["january 5 2025"],  # Invalid date format
        "Task": ["Test Task"],
        "Task Internal ID": [""],
        "Task Description": ["desc"],
        "Time Entry Notes": ["note"],
        "Hours": [2],
        "Client Internal ID": ["clientid"],
        "Client Name": ["Client"],
        "Project Internal ID": [str(uuid.uuid4())],
        "Project Title": ["Project"]
    })

@pytest.fixture
def df_multiple_issues():
    return pd.DataFrame({
        "Date Column": ["not a date"],
        "Task": ["Task with typoos"],
        "Task Internal ID": [""],
        "Task Description": ["desc with typoos"],
        "Time Entry Notes": ["note with typoos"],
        "Hours": ["two and a half"],
        "Client Internal ID": ["clientid"],
        "Client Name": ["Client"],
        "Project Internal ID": [str(uuid.uuid4())],
        "Project Title": ["Project"]
    })

def test_validate_and_correct_csv_integration(monkeypatch, df_sample_task):
    # Mock upload_file_to_cloudinary to return a proper response object
    monkeypatch.setattr(
        "flows.time_trackers_import.upload_file_to_cloudinary",
        lambda **kwargs: {"secure_url": "https://test.com/corrected.csv"}
    )

    # Call the function (this will use the real LLM)
    result_df = validate_and_correct_csv.fn(df_sample_task, "public_id")

    # Assert that the expected values are the same as the input
    assert result_df.iloc[0]["Date Column"] == df_sample_task.iloc[0]["Date Column"]
    assert result_df.iloc[0]["Task"] == df_sample_task.iloc[0]["Task"]
    assert result_df.iloc[0]["Hours"] == df_sample_task.iloc[0]["Hours"]
    assert result_df.iloc[0]["Client Name"] == df_sample_task.iloc[0]["Client Name"]
    assert result_df.iloc[0]["Client Internal ID"] == df_sample_task.iloc[0]["Client Internal ID"]
    assert result_df.iloc[0]["Project Title"] == df_sample_task.iloc[0]["Project Title"]
    assert result_df.iloc[0]["Project Internal ID"] == df_sample_task.iloc[0]["Project Internal ID"]

    # Assert that the blank values was changed from NaN to an empty string
    assert df_sample_task.iloc[0]["Task Internal ID"] == ""
    assert result_df.iloc[0]["Task Internal ID"] == ""

    # Assertion for the task description and time entry notes are less strict, as they can be corrected by the LLM
    # Assert that the task description and time entry notes are not empty
    assert result_df.iloc[0]["Task Description"].strip() != ""
    assert result_df.iloc[0]["Time Entry Notes"].strip() != ""

    # Assert that the task description and the time entry notes are different from the typo input
    original_task_description = df_sample_task.iloc[0]["Task Description"]
    corrected_task_description = result_df.iloc[0]["Task Description"]

    assert corrected_task_description != original_task_description

def test_invalid_hours(monkeypatch, df_invalid_hours):
    monkeypatch.setattr(
        "flows.time_trackers_import.upload_file_to_cloudinary",
        lambda **kwargs: {"secure_url": "https://test.com/corrected.csv"}
    )
    result_df = validate_and_correct_csv.fn(df_invalid_hours, "public_id")
    assert isinstance(result_df, pd.DataFrame)
    # Should be corrected to a numeric value (int, float, or numpy numeric types)
    hours_value = result_df.iloc[0]["Hours"]
    import numpy as np
    assert isinstance(hours_value, (int, float, np.integer, np.floating))
    assert hours_value >= 0

def test_invalid_date(monkeypatch, df_invalid_date):
    monkeypatch.setattr(
        "flows.time_trackers_import.upload_file_to_cloudinary",
        lambda **kwargs: {"secure_url": "https://test.com/corrected.csv"}
    )
    result_df = validate_and_correct_csv.fn(df_invalid_date, "public_id")
    assert isinstance(result_df, pd.DataFrame)
    # Should be corrected to a valid date string (not the original invalid one)
    corrected_date = result_df.iloc[0]["Date Column"]
    assert corrected_date != "january 5 2025"
    assert corrected_date.strip() != ""
    # Check if the corrected date is in MM/DD/YYYY format
    try:
        datetime.strptime(corrected_date, "%m/%d/%Y")
    except ValueError:
        assert False, f"Date Column '{corrected_date}' is not in MM/DD/YYYY format"

def test_multiple_issues(monkeypatch, df_multiple_issues):
    monkeypatch.setattr(
        "flows.time_trackers_import.upload_file_to_cloudinary",
        lambda **kwargs: {"secure_url": "https://test.com/corrected.csv"}
    )
    result_df = validate_and_correct_csv.fn(df_multiple_issues, "public_id")
    assert isinstance(result_df, pd.DataFrame)
    # Date Column should be corrected
    assert result_df.iloc[0]["Date Column"] != "not a date"
    # Hours should be corrected to a numeric value (int, float, or numpy numeric types)
    import numpy as np
    assert isinstance(result_df.iloc[0]["Hours"], (int, float, np.integer, np.floating))
    assert result_df.iloc[0]["Hours"] >= 0
    # Task Description and Time Entry Notes should not be empty
    assert result_df.iloc[0]["Task Description"].strip() != ""
    assert result_df.iloc[0]["Time Entry Notes"].strip() != ""
