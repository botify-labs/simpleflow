# Development Dockerfile; see README.rst
FROM python:3.10
MAINTAINER labs@botify.com

RUN curl -s https://bootstrap.pypa.io/get-pip.py | python - && pip install -U setuptools

WORKDIR /code

ADD pyproject.toml ./
COPY . ./
RUN pip install -e .[dev]
