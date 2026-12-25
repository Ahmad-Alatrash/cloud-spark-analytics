# تشغيل المشروع على GitHub Codespaces

1. أنشئ repository من حسابك الشخصي على GitHub واجعله Private مؤقتًا.
2. فك ضغط الملف وارفع **جميع محتويات المجلد مباشرةً إلى جذر المستودع**. تأكد من وجود المجلد المخفي .devcontainer وفيه devcontainer.json.
3. اضغط Code ثم Codespaces ثم New with options واختر 8-core / 32 GB إن كانت متاحة. لا تضف بطاقة ولا تفعّل الدفع.
4. بعد فتح VS Code على المتصفح، نفّذ في Terminal:

       bash scripts/start_codespaces.sh

5. أرسل صورة نتيجة أمر:

       curl http://localhost:8000/api/cluster

6. من تبويب Ports افتح المنفذ 8000. المنفذ 8080 هو Spark Master، اتركه Private.
7. إذا لم تتوفر 8 أنوية اختر أقرب تكوين متاح وسنذكره في التقرير بوضوح.
8. دون استخدام، أوقف الـ Codespace من https://github.com/codespaces حتى لا يستهلك رصيدك.

**لا تشارك كلمات المرور أو .env، ولا ترفع بيانات شخصية.**

**طريقة بديلة للرفع إذا لم تستطع رفع المجلدات من GitHub:**
أنشئ Codespace للمستودع الفارغ، ثم ارفع ملف ZIP إلى Explorer في VS Code على المتصفح (اسحبه إلى مجلد المستودع). نفّذ في Terminal:

    unzip -o Codespaces_Cloud_Spark_Analytics.zip
    git add .
    git commit -m "Add cloud Spark analytics service"
    git push

بعدها انتقل إلى Ctrl+Shift+P → Codespaces: Rebuild Container حتى تُثبَّت بيئة Docker. إن كان هناك مجلد .devcontainer بالفعل، سيحلّ هذا المشروع مكان إعداداته.
