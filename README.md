# Issız Bölge

Telefonda oynanan, yukarıdan bakışlı (hafif perspektifli) DayZ/Rust tarzı zombi hayatta kalma oyunu.
Tek kişilik oynanabilir; **online modda 10 kişilik odalar**, takım kurma ve takımı yanına çağırma var.

## Klasörler
- `public/index.html` – oyunun kendisi (tek dosya)
- `server.js` – oda sunucusu (bağımlılıksız Node.js; WebSocket + oyun sayfasını sunar)
- `render.yaml` – Render.com kurulum ayarı

## Render'a kurulum (bir kez)
1. https://render.com adresinde GitHub hesabınla giriş yap.
2. **New → Blueprint** seç, `issiz-bolge` deposunu seç ve **Apply** de. (Ya da **New → Web Service**: Runtime *Node*, Build Command `echo hazir`, Start Command `node server.js`, plan *Free*.)
3. Kurulum bitince oyun şu adreste açılır: `https://issiz-bolge.onrender.com` (Render başka bir ad verirse o adres).
4. Bundan sonra GitHub'a gönderilen her değişiklik Render'da otomatik yayına girer.

Ücretsiz planda sunucu 15 dakika boş kalınca uyur; ilk giren oyuncu 30–50 sn bekleyebilir.

## Online nasıl çalışır
- Oyuncular aynı odada aynı haritayı (oda tohumu) görür; konumlar saniyede 10 kez paylaşılır.
- Zombileri odadaki "yönetici" oyuncunun cihazı hesaplar ve herkese yollar; o ayrılırsa görev bir sonrakine geçer.
- Kurulan duvar, kapı, ateş ve sandıklar odadaki herkese görünür. Uyku tulumu kişiseldir.
- Takım: 👥 tuşu → oyuncuya **Takıma çağır**; davet kabul edilince takım kurulur. **📣 Takımı yanıma çağır** takım arkadaşlarına konumunu gösterir.

## Yerelde çalıştırma
```
node server.js
# tarayıcıda http://localhost:8080
```
