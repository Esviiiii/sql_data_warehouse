import Dropzone from "@/components/Dropzone";
import StatusBar from "@/components/StatusBar";
import StreamPanel from "@/components/StreamPanel";

export default function Home() {
  return (
    <div className="flex flex-1 flex-col">
      <header className="border-b border-line">
        <div className="mx-auto flex h-16 w-full max-w-6xl items-center gap-3 px-4 sm:px-8">
          <span className="flex h-8 items-center rounded-lg bg-ink px-2.5 text-[13px] font-bold tracking-[0.08em] text-background">
            KMDW
          </span>
          <span className="text-sm font-medium text-muted">Data warehouse</span>
        </div>
      </header>

      <main className="mx-auto w-full max-w-6xl flex-1 px-4 py-12 sm:px-8 lg:py-20">
        <StatusBar />
        <section aria-label="Upload files">
          <Dropzone />
        </section>
        <StreamPanel />
      </main>
    </div>
  );
}
