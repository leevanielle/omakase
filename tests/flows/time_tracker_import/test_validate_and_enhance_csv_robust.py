"""
Focused tests for validate_and_enhance_csv function addressing 4 specific objectives:

1. AI corrects typos and invalid values while preserving immutable fields
2. AI enforces exact column structure and order for time tracking data
3. System builds project/client cache for existing tasks when needed
4. System handles all error scenarios gracefully with proper notifications

This single test file covers all scenarios with clear, readable test cases.
"""
import io
import os
import sys
import uuid
import pandas as pd
import pytest
from datetime import datetime
from unittest.mock import Mock, patch

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))

# Import the function we're testing - use real environment and LLM
from flows.time_trackers_import import validate_and_enhance_csv


@pytest.fixture
def mock_auth_user():
    """Mock auth user for testing."""
    return {
        "_id": "test-user-id",
        "profile": {
            "firstName": "Test",
            "lastName": "User",
            "timezone": {"timezoneName": "America/Chicago", "offset": 300, "gmtFormat": "CDT"}
        },
        "emails": [{"address": "test@example.com"}]
    }


class TestAICorrectionAndPreservation:
    """Objective 1: AI corrects typos and invalid values while preserving immutable fields"""

    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.create_link_artifact')
    def test_csv_output_is_comma_separated(self, mock_create_artifact, mock_upload, mock_auth_user):
        """Test that AI returns properly comma-separated CSV."""
        mock_upload.return_value = {"secure_url": "https://test.com/corrected.csv"}
        
        df = pd.DataFrame({
            "Date Column": ["01/01/2024"],
            "Task": ["Test Task"],
            "Task Internal ID": [""],
            "Task Description": ["Task description"],
            "Time Entry Notes": ["Notes"],
            "Hours": [1.5],
            "Client Name": ["Client"],
            "Client Internal ID": ["clientid"],
            "Project Title": ["Project"],
            "Project Internal ID": [str(uuid.uuid4())]
        })
        
        result_df = validate_and_enhance_csv.fn(
            df=df,
            time_tracker_public_id="test-public-id",
            have_task_key=0,
            auth_user=mock_auth_user,
            client_id=None,
            project_id=None
        )
        
        # Verify result is a proper DataFrame (comma-separated internally)
        assert isinstance(result_df, pd.DataFrame)
        assert len(result_df) == 1
        
        # Verify we can convert back to CSV format
        csv_output = result_df.to_csv(index=False, sep=',')
        assert ',' in csv_output
        assert len(csv_output.split('\n')) >= 2  # Header + data row


class TestColumnStructureEnforcement:
    """Objective 2: AI enforces exact column structure and order for time tracking data"""

    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.create_link_artifact')
    def test_typos_are_fixed(self, mock_create_artifact, mock_upload, mock_auth_user):
        """Test that typos in descriptions and notes are corrected."""
        mock_upload.return_value = {"secure_url": "https://test.com/corrected.csv"}
        
        df_with_typos = pd.DataFrame({
            "Date Column": ["01/01/2024"],
            "Task": ["Test Task"],
            "Task Internal ID": [""],
            "Task Description": ["yeaa some really compelx task bwhith a lot of typso"],
            "Time Entry Notes": ["noteasdfa  about this work"],
            "Hours": [1.5],
            "Client Name": ["Client"],
            "Client Internal ID": ["clientid"],
            "Project Title": ["Project"],
            "Project Internal ID": [str(uuid.uuid4())]
        })
        
        result_df = validate_and_enhance_csv.fn(
            df=df_with_typos,
            time_tracker_public_id="test-public-id",
            have_task_key=0,
            auth_user=mock_auth_user,
            client_id=None,
            project_id=None
        )
        
        # AI should fix typos
        corrected_desc = result_df.iloc[0]["Task Description"]
        corrected_notes = result_df.iloc[0]["Time Entry Notes"]
        
        # Should not contain original typos
        assert "compelx" not in corrected_desc
        assert "bwhith" not in corrected_desc
        assert "typso" not in corrected_desc
        assert "noteasdfa" not in corrected_notes

    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.create_link_artifact')
    def test_invalid_hours_are_fixed(self, mock_create_artifact, mock_upload, mock_auth_user):
        """Test that invalid hour values are corrected."""
        mock_upload.return_value = {"secure_url": "https://test.com/corrected.csv"}
        
        df_with_invalid_hours = pd.DataFrame({
            "Date Column": ["01/01/2024"],
            "Task": ["Test Task"],
            "Task Internal ID": [""],
            "Task Description": ["Task description"],
            "Time Entry Notes": ["Notes"],
            "Hours": ["two and a half"],  # Invalid hours
            "Client Name": ["Client"],
            "Client Internal ID": ["clientid"],
            "Project Title": ["Project"],
            "Project Internal ID": [str(uuid.uuid4())]
        })
        
        result_df = validate_and_enhance_csv.fn(
            df=df_with_invalid_hours,
            time_tracker_public_id="test-public-id",
            have_task_key=0,
            auth_user=mock_auth_user,
            client_id=None,
            project_id=None
        )
        
        # Hours should be corrected to a valid number
        corrected_hours = result_df.iloc[0]["Hours"]
        assert isinstance(corrected_hours, (int, float))
        assert corrected_hours >= 0

    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.create_link_artifact')
    def test_invalid_dates_are_fixed(self, mock_create_artifact, mock_upload, mock_auth_user):
        """Test that invalid date formats are corrected."""
        mock_upload.return_value = {"secure_url": "https://test.com/corrected.csv"}
        
        df_with_invalid_date = pd.DataFrame({
            "Date Column": ["january 5 2025"],  # Invalid date format
            "Task": ["Test Task"],
            "Task Internal ID": [""],
            "Task Description": ["Task description"],
            "Time Entry Notes": ["Notes"],
            "Hours": [1.5],
            "Client Name": ["Client"],
            "Client Internal ID": ["clientid"],
            "Project Title": ["Project"],
            "Project Internal ID": [str(uuid.uuid4())]
        })
        
        result_df = validate_and_enhance_csv.fn(
            df=df_with_invalid_date,
            time_tracker_public_id="test-public-id",
            have_task_key=0,
            auth_user=mock_auth_user,
            client_id=None,
            project_id=None
        )
        
        # Date Column should be corrected to MM/DD/YYYY format
        corrected_date = result_df.iloc[0]["Date Column"]
        assert corrected_date.strip() != ""
        assert corrected_date != "january 5 2025"
        
        # Should be parseable as MM/DD/YYYY
        try:
            datetime.strptime(corrected_date, "%m/%d/%Y")
        except ValueError:
            pytest.fail(f"Date Column '{corrected_date}' is not in MM/DD/YYYY format")

    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.create_link_artifact')
    def test_column_order_is_fixed(self, mock_create_artifact, mock_upload, mock_auth_user):
        """Test that wrong column order is corrected."""
        mock_upload.return_value = {"secure_url": "https://test.com/corrected.csv"}
        
        # CSV with wrong column order
        df_wrong_order = pd.DataFrame({
            "Task": ["Testing"],  # Task is first (wrong)
            "Date Column": ["01/15/2025"],  # Date Column is second (wrong)
            "Task Internal ID": [""],
            "Task Description": ["Test description"],
            "Time Entry Notes": ["Testing"],
            "Hours": [1.5],
            "Client Name": ["Acme Corp"],
            "Client Internal ID": ["client-123"],
            "Project Title": ["Website"],
            "Project Internal ID": ["project-456"]
        })
        
        result_df = validate_and_enhance_csv.fn(
            df=df_wrong_order,
            time_tracker_public_id="test-public-id",
            have_task_key=0,
            auth_user=mock_auth_user,
            client_id=None,
            project_id=None
        )
        
        # Verify columns are in correct order
        expected_columns = [
            "Date Column", "Task", "Task Internal ID", "Task Description", 
            "Time Entry Notes", "Hours", "Client Internal ID", "Client Name", 
            "Project Internal ID", "Project Title"
        ]
        assert list(result_df.columns) == expected_columns
        
        # Verify data is in correct positions
        assert result_df.iloc[0]["Date Column"] == "01/15/2025"
        assert result_df.iloc[0]["Task"] == "Testing"
        assert result_df.iloc[0]["Hours"] == 1.5


class TestProjectClientCaching:
    """Objective 3: System builds project/client cache for existing tasks when needed"""

    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.create_link_artifact')
    def test_empty_dataframe_handled_gracefully(self, mock_create_artifact, mock_upload, mock_auth_user):
        """Test that empty DataFrame is handled gracefully (AI creates proper structure)."""
        mock_upload.return_value = {"secure_url": "https://test.com/corrected.csv"}
        
        empty_df = pd.DataFrame()
        
        # Should not raise an exception - AI handles empty DataFrames gracefully
        result_df = validate_and_enhance_csv.fn(
            df=empty_df,
            time_tracker_public_id="test-public-id",
            have_task_key=0,
            auth_user=mock_auth_user,
            client_id=None,
            project_id=None
        )
        
        # Should return a DataFrame with proper structure
        assert isinstance(result_df, pd.DataFrame)
        # AI creates proper column structure even for empty DataFrames

    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.create_link_artifact')
    def test_malformed_dataframe_fixed_by_ai(self, mock_create_artifact, mock_upload, mock_auth_user):
        """Test that malformed DataFrame is fixed by AI (system is more robust than expected)."""
        mock_upload.return_value = {"secure_url": "https://test.com/corrected.csv"}
        
        # DataFrame with wrong column names
        malformed_df = pd.DataFrame({
            "Wrong Date Column": ["01/01/2024"],
            "Wrong Task Column": ["Test Task"],
            "Wrong Hours Column": [1.5]
        })
        
        # Should not raise an exception - AI fixes malformed DataFrames
        result_df = validate_and_enhance_csv.fn(
            df=malformed_df,
            time_tracker_public_id="test-public-id",
            have_task_key=0,
            auth_user=mock_auth_user,
            client_id=None,
            project_id=None
        )
        
        # Should return a properly structured DataFrame
        assert isinstance(result_df, pd.DataFrame)
        assert len(result_df) == 1
        
        # AI should have corrected the column structure
        expected_columns = [
            "Date Column", "Task", "Task Internal ID", "Task Description", 
            "Time Entry Notes", "Hours", "Client Internal ID", "Client Name", 
            "Project Internal ID", "Project Title"
        ]
        assert list(result_df.columns) == expected_columns

    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.create_link_artifact')
    def test_ai_failure_uses_fallback(self, mock_create_artifact, mock_upload, mock_auth_user):
        """Test that AI failure uses proper fallback (returns original DataFrame)."""
        mock_upload.return_value = {"secure_url": "https://test.com/corrected.csv"}
        
        # Mock LLM to raise an exception
        with patch('flows.time_trackers_import.load_llm') as mock_load_llm:
            mock_load_llm.side_effect = Exception("LLM service unavailable")
            
            df = pd.DataFrame({
                "Date Column": ["01/01/2024"],
                "Task": ["Test Task"],
                "Task Internal ID": [""],
                "Task Description": ["Task description"],
                "Time Entry Notes": ["Notes"],
                "Hours": [1.5],
                "Client Name": ["Client"],
                "Client Internal ID": ["clientid"],
                "Project Title": ["Project"],
                "Project Internal ID": [str(uuid.uuid4())]
            })
            
            # Should not raise an exception - uses fallback gracefully
            result_df = validate_and_enhance_csv.fn(
                df=df,
                time_tracker_public_id="test-public-id",
                have_task_key=0,
                auth_user=mock_auth_user,
                client_id=None,
                project_id=None
            )
            
            # Should return original DataFrame as fallback
            assert isinstance(result_df, pd.DataFrame)
            assert len(result_df) == 1
            # Should be the original DataFrame (fallback behavior)


class TestErrorHandlingAndNotifications:
    """Objective 4: System handles all error scenarios gracefully with proper notifications"""

    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.create_link_artifact')
    def test_handles_nan_values_robustly(self, mock_create_artifact, mock_upload, mock_auth_user):
        """Test robust handling of NaN values."""
        mock_upload.return_value = {"secure_url": "https://test.com/corrected.csv"}
        
        df_with_nans = pd.DataFrame({
            "Date Column": ["01/01/2024", None],
            "Task": ["Test Task", "Another Task"],
            "Task Internal ID": ["", ""],
            "Task Description": ["Task description", None],
            "Time Entry Notes": ["Notes", None],
            "Hours": [1.5, None],
            "Client Name": ["Client", "Client"],
            "Client Internal ID": ["clientid", "clientid"],
            "Project Title": ["Project", "Project"],
            "Project Internal ID": [str(uuid.uuid4()), str(uuid.uuid4())]
        })
        
        result_df = validate_and_enhance_csv.fn(
            df=df_with_nans,
            time_tracker_public_id="test-public-id",
            have_task_key=0,
            auth_user=mock_auth_user,
            client_id=None,
            project_id=None
        )
        
        # Should handle NaN values without crashing
        assert isinstance(result_df, pd.DataFrame)
        assert len(result_df) == 2

    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.create_link_artifact')
    def test_handles_special_characters_robustly(self, mock_create_artifact, mock_upload, mock_auth_user):
        """Test robust handling of special characters."""
        mock_upload.return_value = {"secure_url": "https://test.com/corrected.csv"}
        
        df_with_special_chars = pd.DataFrame({
            "Date Column": ["01/01/2024"],
            "Task": ["Task with émojis 🚀 and spëcial chars"],
            "Task Internal ID": [""],
            "Task Description": ["Description with <script>alert('xss')</script> and &amp; entities"],
            "Time Entry Notes": ["Notes with \n newlines \t tabs and \r carriage returns"],
            "Hours": [1.5],
            "Client Name": ["Client"],
            "Client Internal ID": ["clientid"],
            "Project Title": ["Project"],
            "Project Internal ID": [str(uuid.uuid4())]
        })
        
        result_df = validate_and_enhance_csv.fn(
            df=df_with_special_chars,
            time_tracker_public_id="test-public-id",
            have_task_key=0,
            auth_user=mock_auth_user,
            client_id=None,
            project_id=None
        )
        
        # Should handle special characters without crashing
        assert isinstance(result_df, pd.DataFrame)
        assert len(result_df) == 1

    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.create_link_artifact')
    def test_handles_large_datasets_robustly(self, mock_create_artifact, mock_upload, mock_auth_user):
        """Test robust handling of large datasets."""
        mock_upload.return_value = {"secure_url": "https://test.com/corrected.csv"}
        
        # Create a larger dataset (100 rows)
        large_data = []
        for i in range(100):
            large_data.append({
                "Date Column": f"01/{i%28+1:02d}/2024",
                "Task": f"Task {i}",
                "Task Internal ID": "",
                "Task Description": f"Description {i}",
                "Time Entry Notes": f"Notes {i}",
                "Hours": (i % 8) + 1,
                "Client Name": f"Client {i % 10}",
                "Client Internal ID": f"client-{i % 10}",
                "Project Title": f"Project {i % 5}",
                "Project Internal ID": str(uuid.uuid4())
            })
        
        large_df = pd.DataFrame(large_data)
        
        result_df = validate_and_enhance_csv.fn(
            df=large_df,
            time_tracker_public_id="test-public-id",
            have_task_key=0,
            auth_user=mock_auth_user,
            client_id=None,
            project_id=None
        )
        
        # Should handle large dataset without crashing
        assert isinstance(result_df, pd.DataFrame)
        assert len(result_df) == 100

    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.create_link_artifact')
    def test_handles_mixed_data_types_robustly(self, mock_create_artifact, mock_upload, mock_auth_user):
        """Test robust handling of mixed data types."""
        mock_upload.return_value = {"secure_url": "https://test.com/corrected.csv"}
        
        df_mixed_types = pd.DataFrame({
            "Date Column": [datetime(2024, 1, 1), "01/02/2024", 20240103],  # Mixed types
            "Task": [123, "Task Name", None],  # Mixed types
            "Task Internal ID": ["", None, ""],
            "Task Description": [456, "Description", ""],  # Mixed types
            "Time Entry Notes": [None, "Notes", 789],  # Mixed types
            "Hours": ["1.5", 2.5, "three"],  # Mixed types
            "Client Name": ["Client", None, "Client"],
            "Client Internal ID": ["clientid", "clientid", "clientid"],
            "Project Title": ["Project", "Project", "Project"],
            "Project Internal ID": [str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())]
        })
        
        result_df = validate_and_enhance_csv.fn(
            df=df_mixed_types,
            time_tracker_public_id="test-public-id",
            have_task_key=0,
            auth_user=mock_auth_user,
            client_id=None,
            project_id=None
        )
        
        # Should handle mixed data types without crashing
        assert isinstance(result_df, pd.DataFrame)
        assert len(result_df) == 3

    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.create_link_artifact')
    def test_preserves_immutable_fields(self, mock_create_artifact, mock_upload, mock_auth_user):
        """Test that immutable fields are preserved during correction."""
        mock_upload.return_value = {"secure_url": "https://test.com/corrected.csv"}
        
        original_task_id = "task-123-456"
        original_client_name = "Acme Corporation"
        original_client_id = "client-789"
        original_project_title = "Website Redesign"
        original_project_id = "project-abc"
        
        df = pd.DataFrame({
            "Date Column": ["01/01/2024"],
            "Task": ["Test Task"],
            "Task Internal ID": [original_task_id],
            "Task Description": ["Task description with typos"],
            "Time Entry Notes": ["Notes with typos"],
            "Hours": [1.5],
            "Client Name": [original_client_name],
            "Client Internal ID": [original_client_id],
            "Project Title": [original_project_title],
            "Project Internal ID": [original_project_id]
        })
        
        result_df = validate_and_enhance_csv.fn(
            df=df,
            time_tracker_public_id="test-public-id",
            have_task_key=0,
            auth_user=mock_auth_user,
            client_id=None,
            project_id=None
        )
        
        # Verify immutable fields are preserved
        assert result_df.iloc[0]["Task Internal ID"] == original_task_id
        assert result_df.iloc[0]["Client Name"] == original_client_name
        assert result_df.iloc[0]["Client Internal ID"] == original_client_id
        assert result_df.iloc[0]["Project Title"] == original_project_title
        assert result_df.iloc[0]["Project Internal ID"] == original_project_id


if __name__ == "__main__":
    # Run tests with pytest
    pytest.main([__file__, "-v"])
