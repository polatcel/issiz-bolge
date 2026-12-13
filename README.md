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

## Kalıcı kayıt (önerilir)
Render'ın ücretsiz sunucusu uyuyup yeniden başlayınca diskteki dosyalar silinir. Odalar, kurulan yapılar ve yerdeki eşyalar kaybolmasın diye ücretsiz bir Upstash Redis veritabanı bağlanır:
1. https://upstash.com → GitHub ile giriş → **Create Database** (Redis, Free, bölge: Frankfurt).
2. Veritabanı sayfasında **REST API** bölümünden `UPSTASH_REDIS_REST_URL` ve `UPSTASH_REDIS_REST_TOKEN` değerlerini kopyala.
3. Render → issiz-bolge → **Environment** → bu iki değişkeni ekle → **Save**. Sunucu yeniden başlar.
Upstash yoksa sunucu `data/rooms.json` dosyasına yazar (yeniden başlatmada silinebilir). Sunucu 1'in haritası sabittir, her durumda aynı kalır.

## Online nasıl çalışır
- Oyuncular aynı odada aynı haritayı (oda tohumu) görür; konumlar saniyede 10 kez paylaşılır.
- Zombileri odadaki "yönetici" oyuncunun cihazı hesaplar ve herkese yollar; o ayrılırsa görev bir sonrakine geçer.
- Kurulan duvar, kapı, ateş ve sandıklar odadaki herkese görünür. Uyku tulumu kişiseldir.
- Bağlantı koparsa oyun uyarı verir ve sunucu geri gelince aynı odaya kendiliğinden döner.
- Evi olan oyuncu odaya girince kaldığı yerden devam eder; evi yoksa rastgele bir yerde başlar (eşyaları kalır).
- Ev Anahtarı ile sahiplenilen evin dolapları depo olur; kapı kapalıyken ev diğer oyunculara kilitlidir (içeriden açılabilir).
- Takım: 👥 tuşu → oyuncuya **Takıma çağır**; davet kabul edilince takım kurulur. **📣 Takımı yanıma çağır** takım arkadaşlarına konumunu gösterir.

## Yerelde çalıştırma
```
node server.js
# tarayıcıda http://localhost:8080
```
