import UploadForm from "@/components/UploadForm";

export default function Home() {
  return (
    <main className="mx-auto w-full max-w-2xl flex-1 px-4 py-16 sm:py-24">
      <h1 className="text-2xl font-semibold tracking-tight">Upload a document</h1>
      <p className="mt-2 text-zinc-600 dark:text-zinc-400">
        Upload CSV, JSON or TXT files. They are stored in Supabase and picked up by the ETL pipeline.
      </p>
      <div className="mt-8">
        <UploadForm />
      </div>
    </main>
  );
}
