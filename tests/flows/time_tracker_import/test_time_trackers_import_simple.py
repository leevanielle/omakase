"""
Simplified tests for time_trackers_import flow focusing on CSV column ordering issues.
"""
import io
import os
import sys
from unittest.mock import Mock, patch, MagicMock
import pandas as pd
import pytest

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Set up environment mocks before any imports
os.environ['CURRENT_ENV'] = 'test'
os.environ['DB_URL'] = 'mongodb://test:test@localhost:27017/test'
os.environ['REDIS_URL'] = 'redis://localhost:6379'


def test_csv_column_order_detection():
    """Test that we can detect when CSV columns are in wrong order."""
    # Case 1: Correct order - Date Column is first column
    correct_csv = """Date Column,Task,Task Internal ID,Task Description,Time Entry Notes,Hours
01/15/2025,Design Homepage,,Homepage design,Working on mockups,3.5"""
    df_correct = pd.read_csv(io.StringIO(correct_csv))
    assert df_correct.iloc[0, 0] == "01/15/2025"  # Date Column in first column
    assert df_correct.iloc[0, 5] == 3.5  # Hours in sixth column
    
    # Case 2: Wrong order - Task name is first column (the reported issue)
    wrong_csv = """Task,Date Column,Task Internal ID,Task Description,Time Entry Notes,Hours
Testing,01/15/2025,,Test description,NaN,NaN"""
    df_wrong = pd.read_csv(io.StringIO(wrong_csv))
    assert df_wrong.iloc[0, 0] == "Testing"  # Task name in first column (wrong!)
    assert pd.isna(df_wrong.iloc[0, 5]) or str(df_wrong.iloc[0, 5]) == "NaN"  # Hours is NaN


def test_validate_csv_structure():
    """Test CSV validation logic for detecting column issues."""
    # Expected column order
    expected_columns = [
        "Date Column", "Task", "Task Internal ID", "Task Description", 
        "Time Entry Notes", "Hours", "Client Internal ID", "Client Name", 
        "Project Internal ID", "Project Title"
    ]
    
    # Test case with wrong column order
    wrong_order_df = pd.DataFrame({
        "Task": ["Testing", "Code Review"],
        "Date Column": ["01/15/2025", "01/16/2025"],
        "Hours": [None, 2.5],
        "Time Entry Notes": [None, "Reviewed PRs"],
    })
    
    # Check that columns are not in expected order
    assert list(wrong_order_df.columns)[:2] != expected_columns[:2]
    
    # Simulate correction - reorder columns
    corrected_df = pd.DataFrame()
    for col in expected_columns:
        if col in wrong_order_df.columns:
            corrected_df[col] = wrong_order_df[col]
        else:
            corrected_df[col] = ""
    
    # Verify correction
    assert list(corrected_df.columns) == expected_columns
    assert corrected_df.iloc[0]["Date Column"] == "01/15/2025"
    assert corrected_df.iloc[0]["Task"] == "Testing"


def test_process_row_with_wrong_column_indices():
    """Test processing a row where columns are accessed with wrong indices."""
    # Mock the row data based on wrong column order
    # row[0] is task name, not date
    # row[5] is NaN, not hours
    row_wrong_order = ["Testing", "01/15/2025", "", "Test description", "Testing notes", None]
    
    # If code assumes row[0] is date and row[5] is hours, it will fail
    try:
        date = row_wrong_order[0]  # Gets "Testing" instead of date
        hours = row_wrong_order[5]  # Gets None/NaN instead of hours
        
        # This would fail in real processing
        assert not date.count("/") == 2  # "Testing" doesn't have date format
        assert hours is None  # Hours is None/NaN
    except:
        pass  # Expected to fail with wrong indices


def test_nan_handling():
    """Test handling of NaN values in critical columns."""
    df_with_nan = pd.DataFrame({
        "Date Column": ["01/15/2025", None, "01/17/2025"],
        "Task": ["Testing", "Code Review", None],
        "Hours": [None, 2, 1.5],
        "Time Entry Notes": ["Testing", "Notes", "More notes"]
    })
    
    # Fill NaN with empty strings (what initialize_csv_processor should do)
    df_filled = df_with_nan.fillna("")
    
    assert df_filled.iloc[0]["Hours"] == ""
    assert df_filled.iloc[1]["Date Column"] == ""
    assert df_filled.iloc[2]["Task"] == ""
    
    # No NaN values should remain
    assert df_filled.isna().sum().sum() == 0


@patch('tasks.manage_envs.get_omakase_env')
@patch('flows.time_trackers_import.load_llm')
@patch('flows.time_trackers_import.upload_file_to_cloudinary')
def test_ai_csv_correction(mock_upload, mock_llm, mock_get_env):
    """Test that AI correctly identifies and fixes column ordering issues."""
    mock_get_env.return_value = 'test'
    from flows.time_trackers_import import validate_and_correct_csv
    
    # Create a CSV with wrong column order
    wrong_order_csv = pd.DataFrame({
        "Task": ["Testing", "Code Review"],
        "Date Column": ["01/15/2025", "01/16/2025"],
        "Task Internal ID": ["", ""],
        "Task Description": ["Test desc", "Review desc"],
        "Time Entry Notes": ["", "Notes"],
        "Hours": ["", "2.5"]
    })
    
    # Expected corrected CSV
    corrected_csv_content = """Date Column,Task,Task Internal ID,Task Description,Time Entry Notes,Hours,Client Internal ID,Client Name,Project Internal ID,Project Title
01/15/2025,Testing,,Test desc,,1.5,,,,
01/16/2025,Code Review,,Review desc,Notes,2.5,,,,"""
    
    # Mock LLM to return corrected CSV
    mock_llm_instance = Mock()
    mock_llm_instance.with_structured_output.return_value.invoke.return_value = {
        "csv": corrected_csv_content,
        "reasoning": "Reordered columns to match expected format. Fixed empty Hours values."
    }
    mock_llm.return_value = mock_llm_instance
    mock_upload.return_value = {"secure_url": "https://test.com/corrected.csv"}
    
    # Run validation
    result = validate_and_correct_csv(wrong_order_csv, "test-public-id")
    
    # Verify columns are now in correct order
    assert result.columns[0] == "Date Column"
    assert result.columns[1] == "Task"
    assert result.columns[5] == "Hours"
    
    # Verify data is preserved correctly
    assert result.iloc[0]["Date Column"] == "01/15/2025"
    assert result.iloc[0]["Task"] == "Testing"


@patch('tasks.manage_envs.get_omakase_env')
@patch('flows.time_trackers_import.get_or_create_task')
@patch('flows.time_trackers_import.odeserver')
def test_process_single_row_correct_indices(mock_odeserver, mock_get_task, mock_get_env):
    """Test that process_single_row uses correct column indices."""
    mock_get_env.return_value = 'test'
    from flows.time_trackers_import import process_single_row
    
    # Mock dependencies
    mock_get_task.return_value = {"_id": "task-123"}
    mock_odeserver.post.return_value = {"ok": True, "data": {"_id": "tracker-123"}}
    
    mock_auth_user = {
        "_id": "user-123",
        "profile": {"timezone": {"offset": 0}}
    }
    
    # Correct column order
    row_data = (0, [
        "01/15/2025",      # 0: Date Column
        "Design Task",     # 1: Task
        "",                # 2: Task Internal ID
        "Description",     # 3: Task Description  
        "Some notes",      # 4: Time Entry Notes
        "3.5",             # 5: Hours
        "client-123",      # 6: Client Internal ID
        "Client Name",     # 7: Client Name
        "project-123",      # 8: Project Internal ID
        "Project"          # 9: Project Title
    ])
    
    result = process_single_row(row_data, 0, mock_auth_user)
    
    # Verify correct data was extracted
    assert result["hours"] == "3.5"
    assert result["time_tracker_id"] == "tracker-123"
    
    # Check that time tracker was created with correct data
    tracker_call = mock_odeserver.post.call_args_list[0]
    assert tracker_call[1]["endpoint"] == "time-trackers"
    assert "times" in tracker_call[1]["data"]


if __name__ == "__main__":
    pytest.main([__file__, "-v"])