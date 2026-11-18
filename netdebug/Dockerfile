# netshoot with the CA roots affected by the eMudhra compromise removed.
# The build fails if either root is still present.
FROM nicolaka/netshoot
RUN apk upgrade --no-cache ca-certificates && \
    ! (openssl crl2pkcs7 -nocrl -certfile /etc/ssl/certs/ca-certificates.crt \
       | openssl pkcs7 -print_certs -noout \
       | grep -qiE "emSign ECC Root CA - G3|AAA Certificate Services")
