include /etc/nginx/conf.d/ink-servers/*.conf;

map $http_upgrade $connection_upgrade {
    default upgrade;
    ''      "";
}

server {
    listen 443 ssl;
    server_name _;

    ssl_certificate /etc/nginx/ssl/cert.pem;
    ssl_certificate_key /etc/nginx/ssl/key.pem;
    ssl_protocols TLSv1.2 TLSv1.3;

    # Must be >= storage.max_file_size. FastINK still enforces its own
    # (configurable) limit; nginx keeps a finite proxy-side bound for v2.
    client_max_body_size 32G;

    include /etc/nginx/conf.d/ink-snippets/*.conf;


    resolver {{ nginx_resolver }} valid=300s;

    include /etc/nginx/conf.d/ink-locations/*.conf;
    include /etc/nginx/conf.d/ink-locations-overlay/*.conf;
}
