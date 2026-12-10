import type { Metadata } from "next";
import { Schibsted_Grotesk } from "next/font/google";
import { version } from "../../package.json";
import "./globals.css";

const schibsted = Schibsted_Grotesk({
  variable: "--font-schibsted",
  subsets: ["latin"],
});

export const metadata: Metadata = {
  title: "KMDW Uploads",
  description: "Upload CSV, JSON, TXT, and XLSX files to the KMDW data warehouse",
};

export default function RootLayout({ children }: LayoutProps<"/">) {
  const commitSha = process.env.VERCEL_GIT_COMMIT_SHA;

  return (
    <html lang="en" className={`${schibsted.variable} h-full antialiased`}>
      <body className="flex min-h-full flex-col bg-background font-sans text-ink">
        {children}
        <footer className="border-t border-line py-3 text-right text-xs text-muted">
          <div className="mx-auto w-full max-w-6xl px-4 sm:px-8">
            Version {version}
            {commitSha && (
              <>
                {" · "}
                <code>{commitSha.slice(0, 7)}</code>
              </>
            )}
          </div>
        </footer>
      </body>
    </html>
  );
}
