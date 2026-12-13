/** @type {import('tailwindcss').Config} */
export default {
  content: ["./index.html", "./src/**/*.{ts,tsx}"],
  darkMode: "class",
  theme: {
    extend: {
      colors: {
        emeraldQ: {
          DEFAULT: "#5EFF88",
          dim: "#29C75E",
          deep: "#0B8F44",
          ink: "#071A0E",
        },
        obsidian: {
          950: "#070A09",
          900: "#0B0F0D",
          850: "#111714",
          800: "#18201C",
        },
      },
      fontFamily: {
        sans: ['"Space Grotesk"', "ui-sans-serif", "system-ui", "sans-serif"],
        mono: ['"JetBrains Mono"', "ui-monospace", "SFMono-Regular", "monospace"],
      },
    },
  },
  plugins: [],
};
