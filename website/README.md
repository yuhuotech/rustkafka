# RustKafka Official Website

Multilingual static site for [RustKafka](https://github.com/yuhuotech/rustkafka), ready for one-click deployment on **Vercel**.

- **Default language**: English (`en`)
- **Supported languages**: English (`en`), Simplified Chinese (`zh-CN`), Traditional Chinese (`zh-TW`), Japanese (`ja`), Korean (`ko`)
- **Deep-linking**: Append `?lang=zh-CN`, `?lang=zh-TW`, `?lang=ja`, or `?lang=ko`

## Local Development

```bash
cd website
npm install
npm run dev
```

## Production Build

```bash
cd website
npm run build
npm run preview
```

## Deploy to Vercel

1. Import the `yuhuotech/rustkafka` repository in the Vercel dashboard.
2. Set **Root Directory** to `website`.
3. Vercel automatically detects Vite (`vercel.json` is preconfigured with `npm run build` and output directory `dist`).
4. Click **Deploy**.
