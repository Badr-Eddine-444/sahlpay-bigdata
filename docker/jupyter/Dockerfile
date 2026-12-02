FROM sahlpay-spark:3.5.1

USER root

RUN pip install --no-cache-dir \
    jupyterlab \
    notebook \
    ipykernel \
    kafka-python \
    networkx \
    matplotlib \
    pyvis

RUN mkdir -p /workspace /home/spark && \
    chown -R spark:spark /workspace /home/spark

USER spark

WORKDIR /workspace

EXPOSE 8888

CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--ServerApp.token=", "--ServerApp.password="]
