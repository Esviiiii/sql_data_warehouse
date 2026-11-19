import Dropzone from "@/components/Dropzone";

const layers = [
  { name: "Bronze", body: "Your file lands here exactly as uploaded, kept for reprocessing.", current: true },
  { name: "Silver", body: "Rows are cleaned, typed and deduplicated." },
  { name: "Gold", body: "Data is modeled into tables ready for reporting." },
];

export default function Home() {
  return (
    <div className="flex flex-1 flex-col">
      <header className="border-b border-line">
        <div className="mx-auto flex h-16 w-full max-w-6xl items-center gap-3 px-4 sm:px-8">
          <span className="flex h-8 items-center rounded-lg bg-ink px-2.5 text-[13px] font-bold tracking-[0.08em] text-white">
            KMDW
          </span>
          <span className="text-sm font-medium text-muted">Data warehouse</span>
        </div>
      </header>

      <main className="mx-auto grid w-full max-w-6xl flex-1 content-start gap-y-10 px-4 py-12 sm:px-8 lg:grid-cols-[minmax(0,1fr)_520px] lg:gap-x-20 lg:gap-y-12 lg:py-24">
        <section className="max-w-xl lg:col-start-1">
          <h1 className="text-[40px] leading-[1.05] font-semibold tracking-[-0.03em] text-ink sm:text-[56px]">
            Send raw data to the warehouse.
          </h1>
          <p className="mt-5 max-w-[46ch] text-lg leading-relaxed text-muted">
            Drop CSV, JSON or TXT exports. Each file is stored privately and queued for the ETL, which carries it
            through three layers.
          </p>
        </section>

        <section aria-label="Upload files" className="lg:col-start-2 lg:row-span-2 lg:row-start-1 lg:pt-2">
          <Dropzone />
        </section>

        <section aria-label="What happens after upload" className="max-w-xl lg:col-start-1">
          <ol className="ml-[13px] border-l border-line">
            {layers.map((layer, i) => (
              <li key={layer.name} className="relative pb-7 pl-7 last:pb-0">
                <span
                  aria-hidden
                  className={`absolute top-0.5 -left-[13px] flex h-[26px] w-[26px] items-center justify-center rounded-full border text-xs font-semibold ${
                    layer.current ? "border-ink bg-ink text-white" : "border-line bg-white text-muted"
                  }`}
                >
                  {i + 1}
                </span>
                <p className="flex items-center gap-2 text-[15px] font-semibold text-ink">
                  {layer.name}
                  {layer.current && (
                    <span className="rounded-full bg-signal/10 px-2 py-0.5 text-xs font-medium text-signal">
                      Uploads start here
                    </span>
                  )}
                </p>
                <p className="mt-1 text-[15px] leading-relaxed text-muted">{layer.body}</p>
              </li>
            ))}
          </ol>
        </section>
      </main>

      <footer className="border-t border-line">
        <p className="mx-auto w-full max-w-6xl px-4 py-6 text-sm text-muted sm:px-8">
          Files are stored in a private Supabase bucket. Nothing is shared publicly.
        </p>
      </footer>
    </div>
  );
}
