"""Legacy entry point. Uses the same historical observations as the main app."""
from app import initialize_app

app = initialize_app()
if __name__ == "__main__":
    app.run()
