All commands should be executed from python folder under repo root directory.
```shell
cd python
```

# TODO:
- Dedup the URLs at group level: URL discover and scan both output the same URL, need to dedup it at Redis level
- Remove unnecessary logs

- Fix playwright spider
- Add USPS address verification if address parsing failed. Try to include those with wrong addresses: like vacant land and ready to built properties
- Add/Create #MLS and parcelNumber (tax) to property



- 3 tables:
property metadata
price history, state
government site metadata

# Install required packages
1. Install packages
    ```shell
    # Keep the virtualenv in python/.venv (VS Code's interpreter setting points here).
    # pipenv uses an existing .venv folder automatically; alternatively
    # `export PIPENV_VENV_IN_PROJECT=1` in your shell (e.g. ~/.zshenv).
    mkdir -p .venv
    pipenv install
    ```

2. Install new packages
    ```shell
    pipenv install <package name>

    # Install dev dependencies
    pipenv install <package name> --dev
    ```

# Prerequisite - before running any python files
```shell
cd houseTracker/python
export PYTHONPATH="$(pwd):$PYTHONPATH"

# Or run set up script:
source ./setupDev.sh
```

# To run the script
1. Use pipenv shell
    ```shell
    pipenv shell
    ```

2. Run the command in pipenv shell
    ```shell
    pipenv run python <your script>.py
    ```

3. To quit from pipenv shell, just type "exit"

# To run unit test:
1. export current directory to python path:
    Need to edit PYTHONPATH to point to repoRoot/python
    ```shell
    cd repoRoot/python
    export PYTHONPATH="$(pwd):$PYTHONPATH"
    ```

2. Run from repoRoot/python:
```shell
pipenv run python ./shared/test/iproperty.test.py
```

# Compile test
```shell
# please do the prerequisite first
mypy ./
```

# Run in local docker mode
```shell
# Start redis
docker compose -f docker/docker-compose.dev.yml up
```

```shell
# Build docker images locally
docker compose -f  docker/docker-compose.yml -f docker/docker-compose.dev.yml build

# Start all services in local docker mode
docker compose -f  docker/docker-compose.yml -f docker/docker-compose.dev.yml up

# Start a subset of services
docker compose -f  docker/docker-compose.yml -f docker/docker-compose.dev.yml up "service1" "service2"

# Start spiders in local docker mode with multiple replicas
docker compose -f  docker/docker-compose.yml -f docker/docker-compose.dev.yml up --scale property-crawler-spider=2
```

# Update python version in pipenv

1. Remove the environment
    ```shell
    pipenv --rm
    ```

2. Update python version in Pipfile
    ```shell
    [requires]
    python_version = "<new version>"
    ```

2. Update the environment
    ```shell
    pipenv update
    ```

# Design
## Data fetch flow
```
StartUrls
    |-> UrlDispatcher
            |-> PropertyUrlQueue
                |-> PropertyCrawler
                    |-> RawPropertyDataQueue
                    |       |-> DbService
                    |               |-> Database
                    |-> RawDataStorage
```

- StartUrls:
Something like https://www.redfin.com/city/16163/WA/Seattle

- PropertyUrlQueue
Message queue for property URL from start URLs, one example property URL: https://www.redfin.com/WA/Seattle/\<address>/home/\<redfin id>. Property URLs can be batched in a single message.

- PropertyCrawler
Request property URL, parse into raw data and store into RawPropertyDataQueue

- DbService
Consume raw data, convert it to more structured data and store data into a DB

- RawDataStorage
Store raw data for record keeping and message playback

### Data fetch flow on AWS

- Lambdas: trigger daily and store start URLs in Redis Stream, also trigger ECS Fargate
- ECS Fargate: spiders read start urls from Redis Stream (URL topic) and start parsing, store raw data to S3 and Redis Stream(raw data topic)
- ECS Fargate: another container to read from Redis stream (raw data topic), parse it and store into DB


## Data update flow for active properties in DB
It is to get in market property and update its state.

```
Database
    |-> ScanService (the update logic is different so cannot simply reuse the crawler logic)
            |-> PropertyUrlQueue
                    |-> PropertyCrawler
                            |-> RawPropertyDataQueue
                                    |-> DbService
                                            |-> Database
```

ECS fargate: container to read from DB, fetch data one more time and update DB

- ScanService
Query DB to get list of in market property, request URL and update its status
