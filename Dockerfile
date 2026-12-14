# Stage 1: Build Node.js dependencies and Svelte components
FROM node:22.23.5 as node-builder

WORKDIR /app

COPY package.json package-lock.json ./
COPY vite.config.js svelte.config.js ./

RUN npm ci

COPY src ./src

# Copy templates directory
COPY templates ./templates

# Other files scanned for Tailwind classes (see @source in src/styles/styles.css)
COPY static/js ./static/js
COPY viewer/forms.py ./viewer/forms.py
COPY viewer/measures ./viewer/measures
COPY viewer/measure_groups ./viewer/measure_groups
COPY viewer/content ./viewer/content

RUN npm run build

# Stage 2: Set up Python environment and run Django
FROM python:3.11-slim

COPY --from=ghcr.io/astral-sh/uv:0.13.4 /uv /uvx /bin/

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libpq-dev \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-group pipeline
ENV PATH="/app/.venv/bin:$PATH"

# Copy the Django project
COPY . .

# Copy ALL built assets from the node-builder stage
COPY --from=node-builder /app/assets /app/assets

# Collect static files
RUN SECRET_KEY=dummy-key-for-build \
    DATABASE_NAME=default_db_name \
    DATABASE_USER=default_user \
    DATABASE_PASSWORD=default_password \
    DATABASE_HOST=default_host \
    DATABASE_PORT=default_port \
    python manage.py collectstatic --noinput

# Expose the port the app runs on
EXPOSE 8000

# Copy the entrypoint script
COPY entrypoint.sh .
RUN chmod +x entrypoint.sh

# Set the entrypoint
ENTRYPOINT ["./entrypoint.sh"]
