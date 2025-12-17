"""
Test file for consultant_pipeline.py
"""

import pytest
import sys
import os

# Add parent directory to Python path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

from flows.consultant_pipeline import build_consultant_embedding_input


def test_build_consultant_embedding_input_empty():
    """Test with empty consultant data"""
    consultant = {}
    result = build_consultant_embedding_input(consultant)
    assert result == ""


def test_build_consultant_embedding_input_basic():
    """Test with basic consultant data"""
    consultant = {
        "profile": {
            "firstName": "John",
            "lastName": "Doe",
            "tagline": "AI Expert",
            "aboutMe": "Experienced in machine learning"
        }
    }
    
    result = build_consultant_embedding_input(consultant)
    
    assert "Name: John Doe" in result
    assert "Tagline: AI Expert" in result
    assert "Experience: Experienced in machine learning" in result


def test_build_consultant_embedding_input_with_skills():
    """Test with skills and expertise"""
    consultant = {
        "profile": {
            "firstName": "Jane",
            "lastName": "Smith", 
            "skillsets": {
                "values": [
                    {"value": "Python"},
                    {"value": "Machine Learning"}
                ]
            },
            "expertise": {
                "answers": [
                    {"value": "AI Development", "rating": 8},
                    {"value": "Data Science", "rating": 9}
                ]
            }
        }
    }
    
    result = build_consultant_embedding_input(consultant)
    
    assert "Name: Jane Smith" in result
    # Skills are intentionally not included
    assert "Expertise: AI Development (rating: 8); Data Science (rating: 9)" in result


def test_build_consultant_embedding_input_with_work_experience():
    """Test with work experience"""
    consultant = {
        "profile": {
            "firstName": "Bob",
            "lastName": "Johnson",
            "workExperiences": [
                {"title": "Senior Developer", "company": "Tech Corp"},
                {"title": "Lead Engineer", "company": "AI Startup"}
            ]
        }
    }
    
    result = build_consultant_embedding_input(consultant)
    
    assert "Name: Bob Johnson" in result
    assert "Work Experience: Senior Developer at Tech Corp; Lead Engineer at AI Startup" in result


def test_build_consultant_embedding_input_with_location():
    """Test with location data"""
    consultant = {
        "profile": {
            "firstName": "Alice",
            "lastName": "Wilson",
            "location": {
                "city": "San Francisco",
                "state": "CA", 
                "country": "USA"
            }
        }
    }
    
    result = build_consultant_embedding_input(consultant)
    
    assert "Name: Alice Wilson" in result
    assert "Location: San Francisco, CA, USA" in result


def test_build_consultant_embedding_input_comprehensive():
    """Test with comprehensive consultant data"""
    consultant = {
        "profile": {
            "firstName": "David",
            "lastName": "Brown",
            "tagline": "Full Stack AI Engineer",
            "aboutMe": "10+ years in AI and web development",
            "skillsets": {
                "values": [
                    {"value": "Python"},
                    {"value": "React"},
                    {"value": "TensorFlow"}
                ]
            },
            "expertise": {
                "answers": [
                    {"value": "Machine Learning", "rating": 9},
                    {"value": "Web Development", "rating": 8}
                ]
            },
            "workExperiences": [
                {"title": "AI Engineer", "company": "Google"},
                {"title": "Full Stack Developer", "company": "Meta"}
            ],
            "location": {
                "city": "New York",
                "state": "NY",
                "country": "USA"
            }
        }
    }
    
    result = build_consultant_embedding_input(consultant)
    
    # Verify all sections are included
    assert "Name: David Brown" in result
    assert "Tagline: Full Stack AI Engineer" in result  
    assert "Experience: 10+ years in AI and web development" in result
    # Skills are intentionally not included
    assert "Expertise: Machine Learning (rating: 9); Web Development (rating: 8)" in result
    assert "Work Experience: AI Engineer at Google; Full Stack Developer at Meta" in result
    assert "Location: New York, NY, USA" in result


def test_build_consultant_embedding_input_handles_missing_fields():
    """Test that missing fields are handled gracefully"""
    consultant = {
        "profile": {
            "firstName": "Sarah",
            # lastName missing
            "skillsets": {
                "values": [
                    {"value": ""},  # empty skill
                    {"value": "Python"}
                ]
            },
            "expertise": {
                "answers": [
                    {"value": "AI", "rating": 0},  # zero rating
                    {"value": "ML", "rating": 7}
                ]
            }
        }
    }
    
    result = build_consultant_embedding_input(consultant)
    
    assert "Name: Sarah" in result
    # Skills are intentionally not included
    assert "Expertise: ML (rating: 7)" in result  # zero rating should be filtered out