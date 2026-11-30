# Dev environment: Java 17 + Python 3.11 + the locked uv environment.
FROM eclipse-temurin:17-jdk

COPY --from=ghcr.io/astral-sh/uv:0.13.8 /uv /uvx /bin/

# Keep Python and the venv in the image, outside the repo that docker-compose mounts at /app,
# so a host .venv never clashes with the container's.
ENV UV_PYTHON_INSTALL_DIR=/opt/python \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_LINK_MODE=copy \
    UV_CACHE_DIR=/tmp/uv-cache \
    HOME=/tmp

WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
COPY src ./src
RUN uv python install 3.11 \
    && uv sync --frozen \
    && chmod -R a+rwX /opt/python /opt/venv /tmp/uv-cache

CMD ["uv", "run", "pytest"]
