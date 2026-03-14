# Build personalizado de Airflow con `my_lib`

Instrucciones rápidas:

- Genera el wheel en `dist/` (si no lo tienes):
```bash
python -m build -w -o dist
```
- Construye la imagen (desde el directorio `dags`):
```bash
docker build -t my-airflow:custom -f Dockerfile.airflow .
```
- Levanta el contenedor (ejemplo mínimo):
```bash
docker run -d --name airflow-custom -p 8080:8080 \
  -v $(pwd)/dags:/opt/airflow/dags \
  my-airflow:custom
```

Opcional: push a registry (DockerHub):
```bash
docker tag my-airflow:custom <tu-registry>/my-airflow:custom
docker push <tu-registry>/my-airflow:custom
```

Nota: si usas `docker-compose`, reemplaza la `image:` por la imagen construida.
