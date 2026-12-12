# Çoklu İş Parçacıklı Üretici-Tüketici ve Kilitlenme Tespit Simülatörü (`os_sim`)

Sakarya Üniversitesi Bilgisayar Mühendisliği Bölümü **2026–2027 Güz İşletim Sistemleri Dersi Projesi** kapsamında C11, POSIX `pthread` ve `semaphore` kullanılarak geliştirilmiş çoklu iş parçacıklı senkronizasyon ve kilitlenme analiz sistemi.

---

## Özellikler

- **Yapılandırılabilir Üretici / Tüketici / Ara Düğüm (Pipeline) Mimarisi:** `A[22]`, `t:60`, `P1>A`, `A>C1`, `B>C3>A`, `P1:10` sözdizimini ve `//` yorumlarını destekleyen ayrıştırıcı (eksik zamanlamalarda uyarı ile varsayılan `10 ms` atama toleransı).
- **Sınırlı Dairesel Tampon ve Kesilebilir Senkronizasyon:** `sem_t` (dolu/boş slot kontrolü) ile `pthread_mutex_t` + `pthread_cond_t` tabanlı kesilebilir kilit (`InterruptibleLock`) birleşimi sayesinde yarış durumlarından arındırılmış yapı ve hızlı temiz kapanış.
- **Gerçek Kilitlenme (Deadlock) Tespiti ve Kurtarma:** Ayrı bir izleme iş parçacığı üzerinden **Kaynak Tahsis Grafiği (RAG)** ve **Bekleme Grafiği (WFG)** üzerinde **3-renkli DFS** ile döngüsel bekleme, uzun süreli bloke olan iş parçacıkları ve kaynak çekişmesi tespiti; kilitlenme test modunda döngü içinden kurban seçimi ile geri çekilme.
- **Yüksek Performanslı Thread-Safe Loglama:** 64 KB `setvbuf` dosya tamponlaması, göreceli nanosaniye/saniye zaman damgası ve simülasyon sonunda ayrıntılı performans özeti (verim, ortalama bekleme, bloke süresi, kilitlenme sıklığı, CPU kullanımı).

---

## Dizin Yapısı

```text
os_project/
├── Makefile
├── README.md
├── .gitignore
├── src/
│   ├── main.c
│   ├── config.c / config.h
│   ├── buffer.c / buffer.h
│   ├── producer.c / producer.h
│   ├── consumer.c / consumer.h
│   ├── deadlock.c / deadlock.h
│   ├── logger.c / logger.h
│   └── common/
│       ├── utils.c / utils.h
├── configs/
│   ├── sample.conf
│   ├── exp1_low.conf
│   ├── exp2_high.conf
│   ├── exp3_deadlock.conf
│   ├── exp4_bottleneck.conf
│   └── exp5_circular.conf
├── logs/
└── docs/
```

---

## Derleme

```bash
# Standart çalıştırılabilir dosya (os_sim)
make

# ThreadSanitizer ile yarış durumu kontrolü için (os_sim_tsan)
make tsan

# Derleme çıktılarını temizle
make clean
```

---

## Kullanım

```bash
./os_sim <yapilandirma_dosyasi> [secenekler]
```

### Seçenekler
- `-t <saniye>`: Yapılandırmadaki çalışma süresini geçersiz kılar (ör. hızlı doğrulama için `-t 5`).
- `-l <dosya>`: Log dosyası yolunu belirler (varsayılan: `logs/<konfig_adi>.log`).
- `-v`: Terminale tüm üretim, tüketim ve kilit alma/bırakma olaylarını yazdırır.
- `-q`: Sessiz mod; terminale yalnızca kilitlenme, hata ve son özet tablosunu yazar.
- `-d`: Kilitlenme test modunu (zıt kilit sırası) zorla etkinleştirir.
- `-h`: Yardım iletisini gösterir.

### Örnek Çalıştırma Komutları

```bash
# PDF örnek yapılandırması (20 sn)
./os_sim configs/sample.conf

# 5 Deney (60 sn)
./os_sim configs/exp1_low.conf
./os_sim configs/exp2_high.conf
./os_sim configs/exp3_deadlock.conf
./os_sim configs/exp4_bottleneck.conf
./os_sim configs/exp5_circular.conf

# ThreadSanitizer ile kısa yarış durumu doğrulaması (5 sn)
./os_sim_tsan configs/exp2_high.conf -t 5
```
