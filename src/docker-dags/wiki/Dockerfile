FROM python:3.8
RUN apt-get update && apt-get install -y \
    libopenblas-dev \
    build-essential
RUN mkdir /wiki
WORKDIR /wiki
COPY . .
RUN pip install -r requirements.txt
WORKDIR /
CMD ["python", "-m", "wiki.wiki" ]
