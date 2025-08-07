from camunda.external_task.external_task import ExternalTask, TaskResult
from camunda.external_task.external_task_worker import ExternalTaskWorker
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import random

# Define the base URL for the Camunda Engine
CAMUNDA_ENGINE_URL = 'http://localhost:8080/engine-rest'

default_config = {
    "maxTasks": 1,
    "lockDuration": 10000,
    "asyncResponseTimeout": 5000,
    "retries": 3,
    "retryTimeout": 5000,
    "sleepSeconds": 30
}


async def condition(task: ExternalTask) -> TaskResult:
    task_name = task.get_topic_name()
    task_id = task.get_task_id()
    task_variables = task.get_variables()
    print("Task Variables:", task_variables)

    age = task_variables.get("age", None)
    print(f"Age received: {age}")
    if int(age) >= 30:
        print("Age is valid for processing")
        return task.complete(global_variables={"Approved": True})
    else:
        print("Age is not valid for processing")
        return task.complete(global_variables={"Approved": False})

    return task.complete()

# async def camunda(task: ExternalTask) -> TaskResult:
#     task_name = task.get_topic_name()
#     task_id = task.get_task_id()
    
#     # Extract variables from the task
#     task_variables = task.get_variables()
#     is_priority = task_variables.get('isPriority', False)  # Default to False if not found
    
#     print(f"Processing task {task_name} with task ID {task_id}")
#     print(f"Task variables: {task_variables}")
    
#     # Process based on the condition from Exclusive Gateway
#     if is_priority:
#         print("Priority is TRUE, processing high priority task.")
#         # Do something specific for high priority tasks, e.g., notify the user
#     else:
#         print("Priority is FALSE, processing normal priority task.")
#         # Do something specific for normal tasks
    
#     # Complete the task and return the result
#     return task.complete()


# New function to handle the second service task (camund2)
async def camunda2(task: ExternalTask) -> TaskResult:
    task_name = task.get_topic_name()
    task_id = task.get_task_id()
    print("entered---->")
    exit()
    
    # Extract variables from the task
    task_variables = task.get_variables()
    is_priority = task_variables.get('isPriority', False)  # Default to False if not found
    new_variable = task_variables.get('new_variable', None)  # Extract the new_variable, defaulting to None

    
    print(f"Processing task {task_name} with task ID {task_id}")
    print(f"Task variables: {task_variables}")
    print(f"New variable: {new_variable}")  # Print the value of new_variable for debugging
  
    # Process based on the condition from Exclusive Gateway
    if is_priority:
        print("Priority is TRUE, processing high priority task (camund2).")
        # Do something specific for high priority tasks for camund2
    else:
        print("Priority is FALSE, processing normal priority task (camund2).")
        # Do something specific for normal tasks for camund2
    
    # Complete the task and return the result
    return task.complete()

# async def false1(task: ExternalTask) -> TaskResult:
#     task_name = task.get_topic_name()
#     task_id = task.get_task_id()
    
#     # Extract variables from the task, defaulting to False if 'isPriority' is not present
#     task_variables = task.get_variables()
#     is_priority = task_variables.get('isPriority', False)  # Default to False if 'isPriority' is not found
    
#     print(f"Processing task {task_name} with task ID {task_id}")
#     print(f"Task variables: {task_variables}")
    
#     # Process based on the condition from the Exclusive Gateway
#     if is_priority:
#         print("Priority is TRUE, processing high priority task.")
#         # Here, you can add any specific logic for high-priority tasks, like notifying the user
#     else:
#         print("Priority is FALSE, processing normal priority task.")
#         # You can add normal task handling logic here
    
#     # Complete the task and return the result
#     return task.complete()

def run_async_function(async_func, task):
    print("run_async_function")
    return asyncio.run(async_func(task))

topics_async = {
    "condition":condition,
    # "camunda": camunda,
    "camunda2": camunda2,
    # "false1": false1
}

# Create a dictionary for the synchronous functions using the wrapper
topics = {topic: (lambda func: lambda task: run_async_function(func, task))(func) for topic, func in topics_async.items()}
print("Subscribed Topics and Functions:", topics)

async def main():
    loop = asyncio.get_event_loop()
    executor = ThreadPoolExecutor(max_workers=40)  # Adjust the number of workers as needed
    tasks = []
    count = 0

    for topic, func in topics.items():
        if topic in ['task1','task2','tasking3']:
            # Spawning multiple workers for each topic
            for _ in range(1):  
                etw = ExternalTaskWorker(count, base_url=CAMUNDA_ENGINE_URL, config=default_config)
                count += 1
                tasks.append(loop.run_in_executor(executor, etw.subscribe, topic, func))
        else:
            # For other topics
            etw = ExternalTaskWorker(count, base_url=CAMUNDA_ENGINE_URL, config=default_config)
            count += 1
            tasks.append(loop.run_in_executor(executor, etw.subscribe, topic, func))

    # Wait for all tasks to complete
    await asyncio.gather(*tasks)

# Run the asyncio event loop
if __name__ == "__main__":
    asyncio.run(main())
