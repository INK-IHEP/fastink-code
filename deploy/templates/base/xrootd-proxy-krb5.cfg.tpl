xrd.port 1098
oss.localroot /xrootd
all.export /{% if xrootd_export_stage %} stage{% endif %}
all.role server
xrootd.seclib libXrdSeckrb5.so
xrootd.seclib libXrdSec.so
sec.protocol unix
sec.protocol krb5 /etc/xrootd/krb5.keytab {{ xrootd_krb5_principal }}
sec.protocol sss -s /etc/xrootd/sss.keytab -c /etc/xrootd/sss.keytab
sec.protbind * only krb5 unix sss
all.adminpath /var/spool/xrootd
all.pidpath /run/xrootd

{% if xrootd_trace %}
xrootd.trace {{ xrootd_trace }}
ofs.trace {{ xrootd_trace }}
xrd.trace {{ xrootd_trace }}
sec.trace {{ xrootd_trace }}
{% endif %}
continue /etc/xrootd/config.d/
