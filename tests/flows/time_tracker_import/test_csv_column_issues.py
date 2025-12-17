"""
Focused tests for CSV column ordering issues in time_trackers_import.
These tests demonstrate the specific problems reported:
- row[0] being task name instead of date
- row[5] being NaN instead of hours
- row[4] being NaN instead of notes
"""
import io
import pandas as pd


def test_csv_column_order_problems():
    """Demonstrate the exact CSV column ordering problems reported."""
    
    # Case 1: CSV with WRONG column order (the reported issue)
    problematic_csv = """Task,Date Column,Task Internal ID,Task Description,Time Entry Notes,Hours
Testing,01/15/2025,,Test description,Testing,NaN
Code Review,01/16/2025,,Review description,NaN,2.5"""
    
    df_wrong = pd.read_csv(io.StringIO(problematic_csv))
    
    # This demonstrates the problem:
    # If code expects standard column order, it will get wrong values
    row = df_wrong.iloc[0].values
    
    # WRONG: Code expects row[0] to be date, but gets task name
    assert row[0] == "Testing"  # Expected date, got task name!
    
    # WRONG: Code expects row[5] to be hours, but gets NaN
    assert pd.isna(row[5]) or str(row[5]) == "NaN"  # Expected hours, got NaN!
    
    # WRONG: Code expects row[4] to be notes, but might get wrong value
    assert row[4] == "Testing"  # This happens to work but column order is still wrong
    
    print("\n=== PROBLEMATIC CSV ===")
    print(f"row[0] (expected Date Column): {row[0]} <- This is the task name!")
    print(f"row[5] (expected Hours): {row[5]} <- This is NaN!")
    print(f"Actual Date Column is at row[1]: {row[1]}")
    print(f"Actual Hours would be at different index\n")


def test_correct_csv_column_order():
    """Show what the correct CSV format should look like."""
    
    # Case 2: CSV with CORRECT column order
    correct_csv = """Date Column,Task,Task Internal ID,Task Description,Time Entry Notes,Hours,Client Internal ID,Client Name,Project Internal ID,Project Title
01/15/2025,Testing,,Test description,Testing,1.5,client-123,Acme Corp,project-456,Website
01/16/2025,Code Review,,Review description,Reviewed PRs,2.5,client-123,Acme Corp,project-456,Website"""
    
    df_correct = pd.read_csv(io.StringIO(correct_csv))
    row = df_correct.iloc[0].values
    
    # With correct order:
    assert row[0] == "01/15/2025"  # Date Column is in correct position
    assert row[1] == "Testing"      # Task name is in correct position
    assert row[5] == 1.5          # Hours is in correct position
    assert row[4] == "Testing"     # Notes is in correct position
    
    print("\n=== CORRECT CSV ===")
    print(f"row[0] (Date Column): {row[0]} ✓")
    print(f"row[1] (Task): {row[1]} ✓")
    print(f"row[5] (Hours): {row[5]} ✓")
    print(f"row[4] (Notes): {row[4]} ✓\n")


def test_column_reordering_solution():
    """Demonstrate how to fix column ordering issues."""
    
    # Start with problematic CSV
    wrong_order_csv = """Task,Date Column,Hours,Time Entry Notes
Testing,01/15/2025,NaN,Testing
Code Review,01/16/2025,2.5,Reviewed PRs"""
    
    df_wrong = pd.read_csv(io.StringIO(wrong_order_csv))
    print("\n=== BEFORE REORDERING ===")
    print(f"Columns: {list(df_wrong.columns)}")
    print(f"First row: {list(df_wrong.iloc[0].values)}")
    
    # Define expected column order
    expected_columns = [
        "Date Column", "Task", "Task Internal ID", "Task Description", 
        "Time Entry Notes", "Hours", "Client Internal ID", "Client Name", 
        "Project Internal ID", "Project Title"
    ]
    
    # Reorder and add missing columns
    df_fixed = pd.DataFrame()
    for col in expected_columns:
        if col in df_wrong.columns:
            df_fixed[col] = df_wrong[col]
        else:
            df_fixed[col] = ""  # Add missing columns with empty values
    
    # Replace NaN with empty strings
    df_fixed = df_fixed.fillna("")
    
    print("\n=== AFTER REORDERING ===")
    print(f"Columns: {list(df_fixed.columns)}")
    print(f"First row: {list(df_fixed.iloc[0].values)}")
    
    # Verify fix
    row = df_fixed.iloc[0].values
    assert row[0] == "01/15/2025"  # Date Column now in correct position
    assert row[1] == "Testing"      # Task now in correct position
    assert row[5] == ""            # Hours was NaN, now empty string


def test_validate_csv_has_required_columns():
    """Test validation to ensure CSV has all required columns in correct order."""
    
    required_columns = [
        "Date Column", "Task", "Task Internal ID", "Task Description", 
        "Time Entry Notes", "Hours", "Client Internal ID", "Client Name", 
        "Project Internal ID", "Project Title"
    ]
    
    # Test various problematic CSVs
    test_cases = [
        {
            "name": "Wrong order",
            "csv": "Task,Date Column,Hours\nTesting,01/15/2025,1.5",
            "expected_valid": False
        },
        {
            "name": "Missing columns", 
            "csv": "Date Column,Task,Hours\n01/15/2025,Testing,1.5",
            "expected_valid": False
        },
        {
            "name": "Correct format",
            "csv": "Date Column,Task,Task Internal ID,Task Description,Time Entry Notes,Hours,Client Internal ID,Client Name,Project Internal ID,Project Title\n01/15/2025,Testing,,,Testing,1.5,,,,",
            "expected_valid": True
        }
    ]
    
    for test_case in test_cases:
        df = pd.read_csv(io.StringIO(test_case["csv"]))
        
        # Check if columns match expected order
        is_valid = list(df.columns) == required_columns
        
        print(f"\n{test_case['name']}: Valid={is_valid}")
        print(f"Columns: {list(df.columns)}")
        
        assert is_valid == test_case["expected_valid"]


def test_handle_nan_in_critical_fields():
    """Test handling of NaN values in critical fields like hours and dates."""
    
    csv_with_nans = """Date Column,Task,Hours,Time Entry Notes
01/15/2025,Testing,NaN,Testing
NaN,Code Review,2.5,Notes
01/17/2025,Deploy,1.5,NaN"""
    
    df = pd.read_csv(io.StringIO(csv_with_nans))
    
    # Check for NaN in critical columns
    critical_issues = []
    
    for idx, row in df.iterrows():
        if pd.isna(row["Date Column"]) or str(row["Date Column"]) == "NaN":
            critical_issues.append(f"Row {idx}: Missing date")
        
        if pd.isna(row["Hours"]) or str(row["Hours"]) == "NaN":
            critical_issues.append(f"Row {idx}: Missing hours")
    
    print("\n=== CRITICAL ISSUES FOUND ===")
    for issue in critical_issues:
        print(issue)
    
    assert len(critical_issues) == 2  # Should find 2 issues
    
    # Fix by replacing NaN with appropriate defaults
    df["Date Column"] = df["Date Column"].fillna("")
    df["Hours"] = df["Hours"].fillna(0)
    df["Time Entry Notes"] = df["Time Entry Notes"].fillna("")
    
    # Verify no more NaN values
    assert df.isna().sum().sum() == 0


if __name__ == "__main__":
    # Run all tests
    test_csv_column_order_problems()
    test_correct_csv_column_order()
    test_column_reordering_solution()
    test_validate_csv_has_required_columns()
    test_handle_nan_in_critical_fields()
    print("\n✅ All tests demonstrate the CSV column ordering issues successfully!")