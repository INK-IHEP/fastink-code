xrd.port 1098
oss.localroot /xrootd
all.export /{% if xrootd_export_stage %} stage{% endif %}
all.role server
xrootd.seclib libXrdSec.so
sec.protocol unix
sec.protocol sss -s /etc/xrootd/sss.keytab -c /etc/xrootd/sss.keytab -r 60 -g -p unix
sec.protbind * only unix sss
all.adminpath /var/spool/xrootd
all.pidpath /run/xrootd

{% if xrootd_trace %}
xrootd.trace {{ xrootd_trace }}
ofs.trace {{ xrootd_trace }}
xrd.trace {{ xrootd_trace }}
sec.trace {{ xrootd_trace }}
{% endif %}
continue /etc/xrootd/config.d/
