import socket
import requests

def check_internet_connection():
    try:
        requests.get("https://www.google.com", timeout=5)
        return True
    except:
        return False

def get_local_ip():
    return socket.gethostbyname(socket.gethostname())