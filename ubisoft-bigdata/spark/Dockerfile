FROM apache/spark:3.5.7-python3

USER root

RUN python3 -c "import urllib.request; \
    urllib.request.urlretrieve( \
        'https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar', \
        '/opt/spark/jars/hadoop-aws-3.3.4.jar'); \
    urllib.request.urlretrieve( \
        'https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar', \
        '/opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar')"

USER spark
