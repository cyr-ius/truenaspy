La documentation de l'api Truesnas est disponible à l'url ci-dessous:

Version 25.04.0
https://api.truenas.com/v25.04/

Version 25.10.0
https://api.truenas.com/v25.10/

Version 26.0.0
https://api.truenas.com/v26.0/

Version 27.0.0
https://api.truenas.com/v27.0/

## Invariants de sécurité

- Aucun secret (`password`, jeton, clé, phrase secrète) n'est écrit dans les journaux, même au niveau DEBUG : tout message journalisé passe par `redact()`, et le résultat d'une réponse dont l'appel n'est plus en attente est masqué. Tests : `tests/test_redact.py`.
- Un appel annulé ou expiré, ou un message JSON de forme inattendue, n'arrête pas le listener. Tests : `tests/test_websocket.py`.
