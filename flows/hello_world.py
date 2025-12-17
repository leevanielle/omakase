"""
Hello World Flow - Your first Omakase flow

This is a minimal flow demonstrating the basic structure.
Run it with: make run-local flow=hello_world
"""
from loguru import logger
from prefect import task
from utils.flow_utils import flow


@task(name="greet", cache_policy=None)
def greet(name: str = "World"):
    """A simple task that logs a greeting"""
    message = f"Hello, {name}!"
    logger.info(message)
    return message


@task(name="count_letters", cache_policy=None)
def count_letters(text: str) -> int:
    """Count letters in a string"""
    count = len(text.replace(" ", ""))
    logger.info(f"Letter count: {count}")
    return count


@flow(name="hello_world")
def hello_world(name: str = "World"):
    """
    A simple hello world flow demonstrating:
    - Task definition with @task decorator
    - Flow definition with @flow decorator
    - Task submission with .submit()
    - Getting results with .result()
    - Task chaining
    """
    logger.info("Starting hello_world flow")

    # Submit tasks and get futures
    greeting_future = greet.submit(name)
    greeting = greeting_future.result()

    # Chain tasks - use output from previous task
    count_future = count_letters.submit(greeting)
    letter_count = count_future.result()

    logger.info(f"Flow complete! Greeting: '{greeting}' ({letter_count} letters)")
    return {"greeting": greeting, "letter_count": letter_count}


def local():
    """Entry point for local development"""
    result = hello_world(name="Omakase User")
    print(f"Result: {result}")


if __name__ == "__main__":
    local()
