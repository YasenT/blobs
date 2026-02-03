#!/usr/bin/env python3
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import logging
import os
import sys
import time
import tomllib
from typing import Optional, Generator, Dict

import pulpcore.client.pulpcore as pulpcore_client
import pulpcore.client.pulp_file as pulp_file_client

from pulpcore.client.pulpcore import Configuration, TasksApi
from pulpcore.client.pulp_file import ContentFilesApi, DistributionsFileApi, RepositoriesFileApi, FileFileDistribution, FileFileRepository

from pulpcore.client.pulp_file.rest import ApiException as FileApiException


def setup_logging() -> logging.Logger:
    logFormatter = logging.Formatter("%(asctime)s - %(filename)s - %(levelname)s - %(message)s")
    logger = logging.getLogger()
    logger.setLevel(logging.DEBUG)

    # Add a console handler
    consoleHandler = logging.StreamHandler()
    consoleHandler.setFormatter(logFormatter)
    logger.addHandler(consoleHandler)

    # Add a file handler
    fileHandler = logging.FileHandler("upload-files-to-pulp.log")
    fileHandler.setFormatter(logFormatter)
    logger.addHandler(fileHandler)

    return logger


logger = setup_logging()

def create_from_config_file(path: Optional[str] = None) -> Configuration:
    """
    Create a Pulp client from a standard configuration file that is
    used by the `pulp` CLI tool
    """
    path = os.path.expanduser(path or "~/.config/pulp/cli.toml")
    with open(path, "rb") as fp:
        config = tomllib.load(fp)["cli"]
        configuration = Configuration()
        configuration.host = config["base_url"]
        #configuration.username = config["username"]
        #configuration.password = config["password"]
        configuration.cert_file = config["cert"]
        configuration.key_file = config["key"]
        configuration.domain = config["domain"]
        configuration.proxy = os.environ.get("HTTPS_PROXY")

    return configuration


def files(source_dir: str) -> Generator[str, None, None]:
    """
    Generator that yields file paths from a source directory.
    """

    for root, _, filenames in os.walk(source_dir):
        for filename in filenames:
            yield os.path.join(root, filename)

def monitor_task(configuration: Configuration, task_href: str):
    """
    Wait for a task to complete.
    """
    pulpcore_api_client = pulpcore_client.ApiClient(configuration)
    task_client = TasksApi(pulpcore_api_client)
    print(f"Waiting for task {task_href} to complete...")
    while True:
        task = task_client.read(task_href)
        if task.state in ["completed", "cancelled", "failed"]:
            return task
        time.sleep(5)


def upload_file(client: pulp_file_client.ApiClient, filepath: str, labels: Dict[str, str]) -> Optional[str]:
    """Upload a single file and return its PRN."""
    content_client = ContentFilesApi(client)
    domain = client.configuration.domain

    file_size = os.path.getsize(filepath)
    relative_path = os.path.basename(filepath)
    logger.info(f"Uploading {filepath} ({file_size / (1024*1024):.2f}MB)")

    try:
        # Create file content by uploading the file
        response = content_client.create(
            file=filepath,
            relative_path=relative_path,
            pulp_labels=labels,
            pulp_domain=domain
        )
        # The create method returns an AsyncOperationResponse, so we need to wait for the task
        task = monitor_task(client.configuration, response.task)
        if task.state == "completed":
            # Get the PRN from the created resources
            prn = task.created_resources[0]
            logger.info(f"Successfully uploaded {filepath} with PRN: {prn}")
            return prn
        else:
            logger.error(f"Failed to upload {filepath}: Task state: {task.state}")
            if task.error:
                logger.error(f"Error: {task.error}")
            return None
    except FileApiException as e:
        logger.error(f"Failed to upload {filepath}: {e.body}")
        return None

def ensure_repository(client: pulp_file_client.ApiClient, name: str) -> FileFileRepository:
    """Try to create repo, else fetch if already exists."""
    repo_client = RepositoriesFileApi(client)
    data = FileFileRepository(name=name, autopublish=True)
    domain = client.configuration.domain
    try:
        repo = repo_client.create(data, pulp_domain=domain)
    except FileApiException as e:
        if "name" in e.body and "unique" in e.body:
            repo_list = repo_client.list(name=name, pulp_domain=domain)
            if repo_list.results:
                repo = repo_list.results.pop()
            else:
                # A different type of repository already exists with this name
                raise e
        else:
            raise e
    return repo

def ensure_distribution(client: pulp_file_client.ApiClient, name: str, repo_href: str, base_path: str) -> str:
    """Try to create distribution, else fetch if already exists."""

    distro_client = DistributionsFileApi(client)
    data = FileFileDistribution(name=name, repository=repo_href, base_path=base_path)
    domain = client.configuration.domain
    try:
        distro_response = distro_client.create(data, pulp_domain=domain)
        task = monitor_task(client.configuration, distro_response.task)
        return task.created_resources[0]
    except FileApiException as e:
        if "name" in e.body and "unique" in e.body:
            distro_list = distro_client.list(name=name, pulp_domain=domain)
            distro = distro_list.results.pop()
        else:
            raise e
    return distro

def add_content_to_repository(client: pulp_file_client.ApiClient, repository: FileFileRepository, content_prns: list[str]):
    """
    Creates a new repository version by adding content to the repository.
    """
    repo_client = RepositoriesFileApi(client)
    response = repo_client.modify(file_file_repository_href=repository.pulp_href, repository_add_remove_content={"add_content_units":content_prns, "remove_content_units":None})
    print(f"Repository Version Create Task: {response.task}")
    task = monitor_task(client.configuration, response.task)
    print(f"Repository Version Task State: {task.state}")
    return task

def main() -> None:
    import os
    if len(sys.argv) != 5:
        print(f"Usage: {sys.argv[0]} <source_dir> <repo_name> <base_path> <pulp_labels_json>")
        sys.exit(1)

    source_dir, repo_name, base_path, labels_arg = sys.argv[1:5]

    try:
        pulp_labels = json.loads(labels_arg)
        if not isinstance(pulp_labels, dict):
            raise ValueError("pulp_labels must be a JSON object")
    except json.JSONDecodeError:
        print("Error: pulp_labels must be valid JSON (e.g. '{\"env\":\"prod\"}')")
        sys.exit(1)

    if not os.path.isdir(source_dir):
        print(f"Error: {source_dir} is not a valid directory.")
        sys.exit(1)

    configuration = create_from_config_file()
    pulpcore_api_client = pulpcore_client.ApiClient(configuration)
    pulp_file_api_client = pulp_file_client.ApiClient(configuration)


    # --- Step 1: Ensure repository ---
    repo = ensure_repository(pulp_file_api_client, repo_name)

    # --- Step 2: Ensure distribution ---
    dist_href = ensure_distribution(pulp_file_api_client, repo_name, repo.pulp_href, base_path)

    # --- Step 4: Upload files in parallel ---
    with ThreadPoolExecutor(max_workers=10) as executor:
        prns = []
        futures = []
        # Walk source directory
        for f in files(source_dir):
            futures.append(executor.submit(upload_file, pulp_file_api_client, f, pulp_labels))

        for future in as_completed(futures):
            prn = future.result()
            if prn:
                prns.append(prn)
                #print(f"Uploaded: {[future]} -> {prn}")

    print(f"Uploaded {len(prns)} files successfully")

    # --- Step 5: Add uploaded content to repository ---
    if prns:
        print("Adding content to repository...")
        task = add_content_to_repository(pulp_file_api_client, repo, prns)
        if task.state == "failed":
            print(f"Failed to add content to repository. Task: {task.pulp_href}")
            print(f"Error: {task.error}")
            sys.exit(1)
        elif task.state == "cancelled":
            print(f"Task was cancelled. Task: {task.pulp_href}")
            sys.exit(1)

    print("All done!")

if __name__ == "__main__":
    main()
