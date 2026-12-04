#!/bin/bash
# AI-IPS Live Dashboard launcher (double-click on macOS)
cd "$(dirname "$0")/../.."
exec .venv/bin/python ids_module/dashboard.py --source simulate
