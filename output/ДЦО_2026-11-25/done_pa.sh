W=/tmp/wpe; rm -rf $W; mkdir -p $W; cd $W
ssh-keyscan -t ed25519 185.130.112.179 2>/dev/null > kh
O="-i /srv/cvm_api/.ssh/id_ed25519 -o UserKnownHostsFile=$W/kh cvm-portal@185.130.112.179"
printf 'ls -l done\n' > b.txt
sftp -b b.txt $O 2>&1 | grep -v '^sftp>' | grep -c 'CVM_PORTAL_ADDR_20261126' | sed 's/^/файлов с паролем в done: /'
cd /; rm -rf $W
