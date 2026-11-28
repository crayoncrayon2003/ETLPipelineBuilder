# 1. Summary
This application is a tool for implementing ETL pipelines.
There are two components:

* Backend App  : The core components of this tool.
* FrontEnd App : The support components of Backend App.

Backend App is a framework for implementing ETL pipelines.

ETL pipeline functions can be added in the form of plugins.

Plugins implement the following:
* Their own names
* Their own parameter schemas
* Their own functions

The Backend App provides a framework for calling plugin groups.
The backend application runs independently as an ETL pipeline.
Refer to "./backend/run_pipeline_directly1.py".

This sample hard-codes the plugin call.　Coding is tedious.
The FrontEnd App supports backend pipeline coding with a GUI.
In order to connect with the FrontEnd App, the Backend App has a REST API.


# 2. Only BuckEnd App
## 2.1. Setup
```
cd backend
python3.9 -m venv env
source env/bin/activate
(env) pip install --upgrade pip setuptools wheel
(env) python install_requirements.py
(env) pip install -e .
```

Spark (used by the `with_spark` plugin):
* `install_requirements.py` installs PySpark 3.5.4, which bundles Spark 3.5. A Java runtime (8, 11 or 17) is required.
* If `SPARK_HOME` is set, it must point to a Spark 3.5.x installation. When it points to another version such as Spark 4, `with_spark` fails with `Constructor org.apache.spark.sql.SparkSession(...) does not exist`. Either point it to Spark 3.5.x or unset it to use the Spark bundled with PySpark.

## 2.2. Run
### 2.2.1. Case1
Run Dummy Server
```
(env) python test/Server/TestWebServer.py
```

Run Pipeline. Do not use authentication credentials. Store the data locally.

```
(env) python run_pipeline_directly1.py
(env) python run_pipeline_directly2.py
```

### 2.2.2. Case2
Run Dummy Server
```
(env) python test/Server/TestWebServerBasicAuth.py
```

Run Pipeline. Use authentication credentials. Store the data locally.
```
(env) python run_pipeline_directly3.py
(env) python run_pipeline_directly4.py
```

### 2.2.3. Case3
Run Dummy Server
```
(env) python test/Server/TestWebServer.py
```

Run Pipeline. Do not use authentication credentials. Store the data in memory.

```
(env) python run_pipeline_directly5.py
```

# 3. BuckEnd App with FrontEnd App
## 3.1. BuckEnd App
### 3.1.1. Setup
```
cd backend
python3.9 -m venv env
source env/bin/activate
pip install --upgrade pip setuptools wheel
python install_requirements.py
pip install -e .
```
For the Spark requirements, see the note in 2.1.

### 3.1.2. Run API Server for FrontEnd App
Start API Server of BuckEnd App
Relative paths in pipeline parameters are resolved from the directory the server is started in (`backend/` in these steps), so `../test/data/...` points to `ETLPipelineBuilder/test/data/...`.
```
python scripts/etlbuilder/api/main.py
```
or
```
uvicorn etlbuilder.api.main:app --host 127.0.0.1 --port 8000 --reload
```

check swagger
```
http://127.0.0.1:8000/docs
```

check rest api
```
curl -X GET "http://127.0.0.1:8000/api/v1/plugins/"
```

## 3.2. FrontEnd App
### 3.2.1. Setup
```
cd frontend
nvm use
node -v
> v22.12.x or later

npm install
```

### 3.2.2. Run FrontEnd App
```
npm start
```
or
```
npm run dev
```

## 3.3. How to Use : Case1 Basic
### 3.3.1. Run Dummy Server
```
python test/Server/TestWebServer.py
```

### 3.3.2. FrontEnd App
#### 3.3.2.1. Run Test
The FrontEnd App is a pipeline editor.
Use FrontEnd App to edit, test, and save the pipeline.

Select a plugin from the menu on the left.
Selecting a plugin will display the plugin parameters on the right side.

#### Node1 : from_http
* Source URL        : http://localhost:8080/device_data.csv
* Output File Path  : ../test/data/Step1/device_data.csv

#### Node2 : with_duckdb
* Source File Path : ../test/data/Step1/device_data.csv
* Output File Path : ../test/data/Step3/run_pipeline_gui.parquet
* SQL    File Path : ../test/data/Step2/step2_with_duckdb.sql

#### Node3 : with_jinja2
* Source File Path : ../test/data/Step3/run_pipeline_gui.parquet
* Output File Path : ../test/data/Step5/run_pipeline_gui.json
* j2     File Path : ../test/data/Step4/step4.j2

#### 3.3.2.2. Run Test
Testing the pipeline with the "Run Test".

#### 3.3.2.3. Save Pipelines
Save the pipeline with the "Save".
For example, save it in the pipeline.json file.
* Save File Path   : ./test/pipelines/pipeline.json

### 3.3.3. BuckEnd App
The BuckEnd App is a pipeline framework.
The BuckEnd App works without the FrontEnd App.

```
(env) python run_pipeline_with_parameter_file1.py ../test/pipelines/pipeline1.json

(env) python run_pipeline_with_parameter_file1.py ../test/pipelines/pipeline2.json
```

### 3.3.4. clean up
### 3.3.4.1. BuckEnd App
```
deactivate
rm -rf env
```

### 3.3.4.2. FrontEnd App
```
rm -rf node_modules
rm package-lock.json
```

## 3.3. How to Use : Case2 Authentication
Please refer to the from_http_with_basic_auth plugin.
To access a web server with basic authentication, you must configure the username and password within its parameters.

For example, a direct configuration might look like this (though this is not recommended for sensitive information):
```
"params": {
  "url": "http://localhost:8080/device_data.csv",
  "output_path": "./test/data/Step1/device_data.csv",
  "username": "testuser",
  "password": "local_secret_password_123"
}
```

When running your Backend Apps, you'll typically encounter two scenarios for managing credentials:


### Scenario 1: Local Development & Testing via GUI
You want to verify that the from_http_with_basic_auth configuration with authentication credentials can access the web server during local development or when testing the pipeline via the GUI.


### Scenario 2: Deployment on AWS
You want to securely set credentials stored in AWS Secret Management services (Secrets Manager, Parameter Store, KMS) when running on AWS environments (e.g., AWS Lambda, AWS Glue).


The Backend App provides a robust mechanism to handle these scenarios using backend/scripts/etlbuilder/core/infrastructure/secret_resolver.py. This resolver automatically determines the execution environment (local or AWS) and fetches secrets from the appropriate source based on explicit prefixes in your configuration.

### How to Configure Credentials:
Define your authentication credentials. For example:
```
MY_HTTP_BASIC_USERNAME="testuser"
MY_HTTP_BASIC_PASSWORD="local_secret_password_123"
```

### For Scenario 1 (Local Development):
Then, configure your plugin parameters using the env:// prefix for local environment variables:
```
"params": {
  "url": "http://localhost:8080/device_data.csv",
  "output_path”: “./test/data/Step1/device_data.csv",
  "username”: "${secrets.env://MY_HTTP_BASIC_USERNAME}",
  "password”: "${secrets.env://MY_HTTP_BASIC_PASSWORD}"
}
```

### For Scenario 2 (Deployment on AWS):
Do not use backend/.env. Instead, leverage AWS Secret Management services.
The secret_resolver supports fetching secrets from AWS Secrets Manager, AWS Systems Manager Parameter Store, and decrypting data with AWS Key Management Service (KMS) using explicit prefixes.

Here are examples of how to configure your plugin parameters for AWS environments:

#### Using AWS Secrets Manager:
```
"params": {
  "url": "http://localhost:8080/device_data.csv",
  "output_path": "./test/data/Step1/device_data.csv",
  "username": "${secrets.aws_secretsmanager://prod/MyApi/credentials@username}",
  "password": "${secrets.aws_secretsmanager://prod/MyApi/credentials@password}"
}
```

#### Using AWS Systems Manager Parameter Store:
```
"params": {
  "url": "https://service.example.com/info",
  "output_path": "./output/info.txt",
  "username": "${secrets.aws_parameterstore:///prod/MyService/HttpUser}",
  "password": "${secrets.aws_parameterstore:///prod/MyService/HttpPassword?with_decryption=true}"
}
```

#### Using AWS Key Management Service (KMS) for decryption:
```
"params": {
  "url": "https://secure-api.example.com/data",
  "output_path": "./output/secure_data.json",
  "api_token": "${secrets.aws_kms_decrypt://AQICAHg...[Base64 Encoded Ciphertext]...}"
}
```

## 3.3. How to Use : Case3 AWS Glue : Hardcoding
Run the following command locally
```
git clone https://github.com/crayoncrayon2003/ETLPipelineBuilder.git
cd ETLPipelineBuilder/backend
python3.9 -m venv env
source env/bin/activate
pip install --upgrade pip setuptools wheel
python install_requirements.py
pip install -e .
python setup.py sdist bdist_wheel

aws s3 cp dist/<name>.whl s3://<bucket_name>/lib/
```

Configure the following in AWS. ex.Glue
* Script path    (default)       : s3://<bucket_name>/scripts/
* Temporary path (default)       : s3://<bucket_name>/temporary/
* Python library path            : s3://<bucket_name>/lib/<wheelname>.whl

Sample code for Glue Python Shell

```
from etlbuilder.core.pipeline.step_executor import StepExecutor
from etlbuilder.core.data_container.container import DataContainer

step_executor = StepExecutor()

http_params = {
    "url": "https://<sample.com>/device_data.csv",
    "output_path": "s3://<bucket_name>/device_data2.csv",
    "username": "${secrets.aws_secretsmanager://<secretsmanager_name>@<key_username>}",
    "password": "${secrets.aws_secretsmanager://<secretsmanager_name>@<key_password>}"
}
http_step_config = {
    "name": "step1",
    "plugin": "from_http_with_basic_auth",
    "params": http_params
}
http_result_container = step_executor.execute_step(http_step_config, inputs={})


duckdb_params = {
    "input_path": "s3://<bucket_name>/device_data.csv",
    "input_encoding": "cp932",
    "output_path": "s3://<bucket_name>/run_pipeline_directly.parquet",
    "query_file": "s3://<bucket_name>/step2_with_duckdb.sql",
    "table_name": "source_data"
}
duckdb_step_config = {
    "name": "step2_with_duckdb",
    "plugin": "with_duckdb",
    "params": duckdb_params
}
duckdb_result_container = step_executor.execute_step(duckdb_step_config, inputs={"input_data": http_result_container})
```

## 3.4. How to Use : Case4 AWS Glue : Configurationfile
Run the following command locally
```
git clone https://github.com/crayoncrayon2003/ETLPipelineBuilder.git
cd ETLPipelineBuilder/backend
python3.9 -m venv env
source env/bin/activate
pip install --upgrade pip setuptools wheel
python install_requirements.py
pip install -e .
python setup.py sdist bdist_wheel

aws s3 cp dist/<name>.whl s3://<bucket_name>/lib/
```

Configure the following in AWS. ex.Glue
* Script path    (default)       : s3://<bucket_name>/scripts/
* Temporary path (default)       : s3://<bucket_name>/temporary/
* Python library path            : s3://<bucket_name>/lib/<wheelname>.whl

Job parameters
* --config_file                  : s3://<bucket_name>/config/config.json

Write code in the Glue Python Shell. Refer to ETLPipelineBuilder/backend/run_pipeline_with_parameter_file1.py.

sample of config.json
```
{
  "name": "Untitled Pipeline",
  "schedule": null,
  "nodes": [
    {
      "id": "node-from_http_with_basic_auth-1755308197399",
      "plugin": "from_http_with_basic_auth",
      "params": {
        "url": "https://<sample.com>/device_data.csv",
        "output_path": "s3://<bucket_name>/device_data2.csv",
        "username": "${secrets.aws_secretsmanager://<secretsmanager_name>@<key_username>}",
        "password": "${secrets.aws_secretsmanager://<secretsmanager_name>@<key_password>}"
      },
      "_ui": {
        "position": {
          "x": 109,
          "y": 167.5
        }
      }
    },
    {
      "id": "node-with_duckdb-1755308214657",
      "plugin": "with_duckdb",
      "params": {
        "input_path": "s3://<bucket_name>/device_data.csv",
        "input_encoding": "cp932",
        "output_path": "s3://<bucket_name>/run_pipeline_directly.parquet",
        "query_file": "s3://<bucket_name>/step2_with_duckdb.sql",
        "table_name": "source_data"
      },
      "_ui": {
        "position": {
          "x": 367.79300652504367,
          "y": 276.3360964157011
        }
      }
    }
  ],
  "edges": [
    {
      "source_node_id": "node-from_http_with_basic_auth-1755308197399",
      "target_node_id": "node-with_duckdb-1755308214657",
      "target_input_name": "input_data"
    }
  ]
}
```

## 3.5. How to Use : Case5 Persistent Server : The service is controlled by the client.
Runs as a persistent server that dynamically constructs a pipeline based on client instructions.

start server
```
python scripts/etlbuilder/api/main.py
```

example of a client request
```
python call_controlled_service.py
```

## 3.5. How to Use : Case6 Persistent Server : The service is controlled by the startup configuration.
server configuration file is located in backend/scripts/config.

start server
```
python scripts/etlbuilder/api/main.py
```

example of a client request
```
python call_configured_service.py
```
