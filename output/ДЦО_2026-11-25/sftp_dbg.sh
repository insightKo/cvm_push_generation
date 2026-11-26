W=/tmp/wpd; rm -rf $W; mkdir -p $W; cd $W
ssh-keyscan -t ed25519 185.130.112.179 2>/dev/null > kh; wc -c kh
printf 'get manifest.json m.json\nls -l done\nls -l\n' > b.txt
sftp -b b.txt -i /srv/cvm_api/.ssh/id_ed25519 -o UserKnownHostsFile=$W/kh cvm-portal@185.130.112.179 2>&1 | grep -v '^-.*2026[01][0-9]\{4\}_[0-9]*_[^CP]' | tail -15
ls -la; cat m.json 2>/dev/null; cd /; rm -rf $W
