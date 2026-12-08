# Installation Instructions for `arm64` Machines


## Overview
As of this writing, the MIT Data Warehouse is an Oracle 11.x instance, which requires a "thick" 
connection to connect from a python context.  Unfortunately, Oracle has not made available a 
client for `arm64` architecture, which Apple Silicon M-series chips are.

However, Apple's Rosetta 2 allows for running `x86` software.  These instructions outline how to
use `uv` to create an `x86` python virtual environment that supports the Oracle `x86` client for
Mac OS.

The overall approach is:
- create an `x86` python virtual environment with `uv`
- install dependencies
- install an `x86` Oracle client via an `x86` version of Homebrew

From there, all that is required for local development is using the virtual environment
like normal!  There is no need for `x86` shells after the initial setup.

NOTE: _none_ of this is needed if on an `x86` architecture (e.g. Linux machine) or for the Docker container
that is built.  This is purely to enable a non-Docker context for development on an `arm64` machine.

## Installation

### 1- Ensure Rosetta 2 is installed

```shell
softwareupdate --install-rosetta --agree-to-license
```

### 2- Create an `x86` python virtual environment

`uv` can download and use an `x86_64` build of Python directly, which runs via Rosetta 2:

```shell
uv venv .venv --python cpython-3.13-macos-x86_64-none
```

Then run `make install`.  Because `.venv` already exists, `make install` will not recreate it and
will install dependencies into the `x86` virtual environment:

```shell
make install
```

### 3- Install an `x86` version of Homebrew

Start an `x86`/`i386` architecture shell via Rosetta:
```shell
arch -x86_64 zsh
```

This will install an additional `x86` version of Homebrew alongside any pre-existing `arm64` version installed
```shell
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
```

Confirm the correct version of homebrew will be used for commands below.  The key here is looking
for `/usr/local/bin` in the path where the `arm64` version is usually located in `/opt/homebrew/`
```shell
/usr/local/bin/brew --version
```

### 4- Install Oracle client

Still in the `x86` shell, use the `x86` version of brew to install the Oracle client

```shell
/usr/local/bin/brew tap InstantClientTap/instantclient
/usr/local/bin/brew trust --formula instantclienttap/instantclient/instantclient-basiclite
/usr/local/bin/brew install instantclient-basiclite
```

Then set a required environment variable in the `.env` file.  This gives the python library
enough context to know where to look for the Oracle client library files that were installed
```shell
DYLD_LIBRARY_PATH=/usr/local/lib:$DYLD_LIBRARY_PATH
```

### 5- Confirm virtual environment works as expected

Close out the `x86` shell and open a new one in this app project directory.

Open an Ipython shell, loading the `.env` file
```shell
uv run --env-file .env ipython
```

From Ipython, perform the following to confirm the python virtual environment architecture
```python
import platform

platform.machine()
# Out[2]: 'x86_64'  <----- confirm this is x86_64 and not arm64
```

Lastly, we can initialize the Oracle client library and ensure no errors
```python
import oracledb

oracledb.init_oracle_client()
# No output, no errors is what we're looking for!
```

## Troubleshooting

### Cannot locate `libclntsh.dylib`

If when attempting `oracledb.init_oracle_client()` you are met with the following error:

```text
DatabaseError: DPI-1047: Cannot locate a 64-bit Oracle Client library: "dlopen(libclntsh.dylib, 0x0001)...
```

This suggests that the environment variable `DYLD_LIBRARY_PATH=/usr/local/lib:$DYLD_LIBRARY_PATH` is not set.  Ensure this is present in the 
`.env` file and that you are passing `--env-file .env` to `uv run` (e.g. `uv run --env-file .env ipython`).  Unlike `pipenv`, `uv run` does
not load the `.env` file automatically.
