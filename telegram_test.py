import urllib.request
import urllib.parse

token = '8568108459:AAEGMWStMpj55LTre-aqbsSqFTInASLezVo'
chat_id = '6726445596'
message = 'Testnachricht vom Polymarket-Bot: Telegram-Verbindung erfolgreich.'
url = f'https://api.telegram.org/bot{token}/sendMessage'
data = urllib.parse.urlencode({'chat_id': chat_id, 'text': message}).encode()
req = urllib.request.Request(url, data=data)
with urllib.request.urlopen(req, timeout=10) as resp:
    print(resp.read().decode())
